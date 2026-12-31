"""A third source type that lives outside the core, used to prove pluggability."""

from pydantic import PrivateAttr

from datyvia.core.errors import SourceUnavailable
from datyvia.core.models import (AssetDescriptor, DiscoveryPage, LineagePair, OperationCapability, ResultField,
                                 ResultPage)
from datyvia.core.plugin import Manifest, Plugin, Session

CAPS = {"read": OperationCapability(filter_operators=["eq"], pagination=True), "sample": OperationCapability(),
        "profile": OperationCapability()}


class MemoryTable(AssetDescriptor):
    """The mock source's own table. Its rows are private, so they never reach metadata."""

    _rows: list = PrivateAttr(default_factory=list)


def table(*path, native_id=None, fields=("id", "name"), rows=()):
    a = MemoryTable(kind="table", path=list(path), native_id=native_id, facets={
        "schema": {"origin": "declared", "fields": [{"name": f, "type": "string", "native_type": "s", "nullable": True} for f in fields]}})
    a._rows = [list(r) for r in rows]
    return a


class MemoryPlugin(Plugin):
    manifest = Manifest(name="memory", version="1", contract_version=3, description="test", secrets={"password": "any"}, capabilities=CAPS)

    def __init__(self):
        self.assets, self.lineage, self.fail_after, self.calls, self.error = [], [], None, 0, None

    def connect(self, config, secrets):
        return MemorySession(self)

    def capabilities(self, asset):
        # Claims more than the manifest allows; the core must remove it.
        return {} if asset.kind == "container" else {**CAPS, "native_query": OperationCapability()}


class MemorySession(Session):
    def __init__(self, plugin):
        self.p = plugin

    def check(self):
        return {"warnings": []}

    def discover(self, cursor):
        i = int(cursor or 0)
        if self.p.fail_after is not None and i >= self.p.fail_after:
            raise SourceUnavailable("asleep")
        return DiscoveryPage(assets=self.p.assets[i:i + 1], next_cursor=str(i + 1) if i + 1 < len(self.p.assets) else None)

    def extract_lineage(self):
        return [LineagePair(upstream=a, downstream=b) for a, b in self.p.lineage]

    def read(self, asset, req, limits):
        self.p.calls += 1
        if self.p.error:
            raise self.p.error
        names = [f["name"] for f in asset.schema_fields()]
        rows = next(a._rows for a in self.p.assets if a.path == asset.path)
        for c in req.conditions():
            rows = [r for r in rows if r[names.index(c.field)] == c.value]
        want = req.fields or names
        i = int(req.cursor or 0)
        return ResultPage(fields=[ResultField(name=n, type="string") for n in want],
                          rows=[[r[names.index(n)] for n in want] for r in rows[i:i + req.limit]],
                          next_cursor=str(i + req.limit) if len(rows) > i + req.limit else None)

    def sample(self, asset, req, limits):
        page = self.read(asset, type("R", (), {"conditions": lambda s: [], "fields": req.fields, "cursor": None,
                                               "limit": req.limit})(), limits)
        page.next_cursor, page.notes = None, {"method": "first rows"}
        return page

    def profile(self, asset, req, limits):
        """The smallest value of each field."""
        page = self.sample(asset, type("R", (), {"fields": req.fields, "limit": 1000})(), limits)
        page.rows, page.notes = [[min(column) for column in zip(*page.rows)]], {}
        return page
