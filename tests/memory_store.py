"""An object store in memory that treats keys like file paths, as some real ones do."""

from datyvia.core.errors import NotFound
from datyvia.core.models import AssetDescriptor, Content, DiscoveryPage, Item, ItemPage, OperationCapability, plain_key
from datyvia.core.plugin import Manifest, Plugin, Session


def scope(*path, prefix=None):
    prefix = (path[-1] if len(path) > 1 else "") if prefix is None else prefix
    return AssetDescriptor(kind="object_group" if prefix else "object_store", path=list(path),
                           native_id="/".join(path[:1]) + ":" + prefix,
                           facets={"storage": {"container": path[0], "prefix": prefix}})


class StorePlugin(Plugin):
    manifest = Manifest(name="store", version="1", contract_version=3, description="test", secrets={},
                        config={"x": "any"},
                        capabilities={k: OperationCapability() for k in ("list", "stat", "download")})

    def __init__(self, items):
        self.items, self.assets, self.calls, self.closed, self.leak = items, [], 0, 0, False
        self.chunks = lambda data: [data[i:i + 4] for i in range(0, len(data), 4)]
        self.size = len
        self.connected = []

    def connect(self, config, secrets):
        self.connected.append(config)
        return StoreSession(self)

    def capabilities(self, asset):
        return dict(self.manifest.capabilities) if "storage" in asset.facets else {}


class StoreSession(Session):
    def __init__(self, plugin):
        self.p = plugin

    def check(self):
        return {}

    def discover(self, cursor):
        return DiscoveryPage(assets=[a.model_copy(deep=True) for a in self.p.assets])

    def _get(self, key):
        self.p.calls += 1
        try:
            return self.p.items[plain_key(key)]
        except KeyError:
            raise NotFound(f"{key} is not here") from None

    def list_items(self, asset, req, limits):
        self.p.calls += 1
        prefix = req.prefix or asset.facets["storage"]["prefix"]
        keys = [k for k in sorted(self.p.items) if k.startswith(prefix) and k > (req.cursor or "")
                and (self.p.leak or asset.owns(k))]
        page = [Item(key=k, size=len(self.p.items[k])) for k in keys[:req.limit]]
        return ItemPage(items=page, next_cursor=page[-1].key if len(keys) > req.limit else None)

    def stat_item(self, asset, req, limits):
        return Item(key=req.key, size=len(self._get(req.key)))

    def open_item(self, asset, req, limits):
        data = self._get(req.key)

        def close():
            self.p.closed += 1
        return Content(Item(key=req.key, size=self.p.size(data), content_type="text/html", version='"v1"'),
                       iter(self.p.chunks(data)), close)
