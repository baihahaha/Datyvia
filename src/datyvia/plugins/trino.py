"""Trino plug-in. One source is one Trino catalog, usually of Iceberg tables.

Iceberg tables get more than other tables: a stable identity, a row count, and
pages that all come from one snapshot. The plug-in only ever sends queries.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import re
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, InvalidOperation
from typing import Any, NamedTuple
from uuid import UUID
from zoneinfo import ZoneInfo

import httpx

from ..core.errors import (DatyviaError, InvalidRequest, LimitExceeded, SourceDenied, SourceError, SourceTimeout,
                           SourceUnavailable, StaleMetadata, UnsupportedCapability)
from ..core.models import (AssetDescriptor, Capabilities, Condition, DiscoveryPage, Limits, LineagePair,
                           NativeQueryRequest, OperationCapability, ProfileRequest, ReadRequest, ResolvedAsset,
                           ResultField, ResultPage, SampleRequest)
from ..core.plugin import Manifest, Plugin, Session
from ..core.values import encode

OPERATORS = {"eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}
TYPES = {"bigint": "int64", "integer": "int32", "smallint": "int32", "tinyint": "int32", "decimal": "decimal",
         "double": "float64", "real": "float64", "varchar": "string", "char": "string", "boolean": "boolean",
         "date": "date", "time": "time", "timestamp": "timestamp", "timestamp with time zone": "timestamptz",
         "json": "json", "map": "json", "row": "json", "array": "array", "varbinary": "binary", "uuid": "uuid"}
ORDERED = {"int64", "int32", "decimal", "float64", "string", "date", "time", "timestamp", "timestamptz"}
# Rows that are equal in all their fields are interchangeable, so an order over all fields makes pages exact.
SORTABLE = ORDERED | {"boolean", "uuid", "binary"}
SAMPLE_WINDOW = 10_000
PROFILE_WINDOW = 100_000
SCAN = Limits(timeout_seconds=60)
SCAN_THREADS = 8

INTEGER = re.compile(r"[+-]?\d+", re.ASCII)
MOMENT = re.compile(r"(\d{4}-\d\d-\d\d)(?:[ T](\d\d:\d\d(?::\d\d(?:\.\d{1,12})?)?))? ?(Z|[+-]\d\d:\d\d)?", re.ASCII)
CLOCK = re.compile(r"\d\d:\d\d(:\d\d(\.\d{1,12})?)?", re.ASCII)
LEADING = re.compile(r"(?:\s|\(|--[^\n]*(?:\n|$)|/\*.*?\*/)*", re.DOTALL)


class Result(NamedTuple):
    columns: list[dict[str, Any]]
    rows: list[list[Any]]
    query_id: str


class TrinoError(Exception):
    """What Trino said, before it is known what it means for the request."""

    def __init__(self, error: dict[str, Any]):
        super().__init__(error.get("message", ""))
        self.name = error.get("errorName", "")
        self.type = error.get("errorType", "")

    def translate(self, native: bool = False) -> DatyviaError:
        text = f"Trino: {self}"
        if self.name in ("TABLE_NOT_FOUND", "COLUMN_NOT_FOUND", "SCHEMA_NOT_FOUND") and not native:
            return StaleMetadata(f"{text}. Rescan the source.", details={"reason": "source_changed"})
        if self.name == "PERMISSION_DENIED":
            return SourceDenied(f"the source account is not allowed: {self}")
        if self.name in ("EXCEEDED_TIME_LIMIT", "ABANDONED_QUERY"):
            return SourceTimeout(text)
        if self.name in ("SERVER_STARTING_UP", "SERVER_SHUTTING_DOWN", "NO_NODES_AVAILABLE", "QUERY_QUEUE_FULL"):
            return SourceUnavailable(text, retry_after=30)
        if self.type == "USER_ERROR":
            return InvalidRequest(text)
        return LimitExceeded(text) if self.type == "INSUFFICIENT_RESOURCES" else SourceError(text)


class TrinoPlugin(Plugin):
    manifest = Manifest(
        name="trino", version="0.1.0", contract_version=3, description="Iceberg and other tables, through Trino",
        secrets={"url": "Address with the user, such as https://user:password@trino.example.com"},
        config={"catalog": "The Trino catalog to read", "schemas": "Only these schemas, separated by commas"},
        native_properties={"comment": "Comment set in Trino", "connector": "Trino connector of the catalog",
                           "readable": "Whether the source account can read it, and a view's sources are known",
                           "problem": "Why it is not readable"},
        capabilities={
            "read": OperationCapability(filter_operators=[*OPERATORS, "in", "is_null"], sort=True, pagination=True),
            "sample": OperationCapability(), "profile": OperationCapability(),
            "native_query": OperationCapability(max_results=1000),
        })

    def validate_config(self, config: dict[str, Any]) -> None:
        if not config.get("catalog") or not isinstance(config["catalog"], str):
            raise InvalidRequest("trino needs the setting 'catalog'")
        if "schemas" in config and not (isinstance(config["schemas"], str) and _names(config["schemas"])):
            raise InvalidRequest("'schemas' must name at least one schema, or be left out")

    def target(self, config: dict[str, Any], secrets: dict[str, str]) -> Any:
        address = _address(secrets["url"])
        return [address.scheme, address.host, address.port, config["catalog"]]

    def connect(self, config: dict[str, Any], secrets: dict[str, str]) -> Session:
        return TrinoSession(secrets["url"], config["catalog"], _names(config.get("schemas", "")))

    def capabilities(self, asset: AssetDescriptor) -> Capabilities:
        if asset.kind not in ("table", "view") or not asset.native_properties.get("readable"):
            return {}
        caps = {k: v for k, v in self.manifest.capabilities.items() if k != "native_query"}
        if not _is_iceberg(asset):
            # Without a snapshot, pages could come from different versions of the data.
            caps["read"] = caps["read"].model_copy(update={"pagination": False})
        return caps


def _address(url: str) -> httpx.URL:
    try:
        address = httpx.URL(url)
    except httpx.InvalidURL:
        address = httpx.URL("")
    if address.scheme not in ("http", "https") or not address.host or not address.username:
        raise InvalidRequest("the Trino address must look like https://user:password@host")
    if address.password and address.scheme != "https":
        raise InvalidRequest("a Trino password can only be sent over https")
    return address


class TrinoSession(Session):
    def __init__(self, url: str, catalog: str, schemas: list[str]):
        address = _address(url)
        self._catalog, self._schemas = catalog, schemas
        self._http = httpx.Client(
            base_url=address.copy_with(username=None, password=None, path="/", query=None), timeout=httpx.Timeout(30, connect=15),
            auth=(address.username, address.password) if address.password else None,
            headers={"X-Trino-User": address.username, "X-Trino-Source": "datyvia", "X-Trino-Catalog": catalog,
                     "X-Trino-Time-Zone": "UTC",
                     # Without this, Trino rounds times to milliseconds and does not say so.
                     "X-Trino-Client-Capabilities": "PARAMETRIC_DATETIME"})

    def close(self) -> None:
        self._http.close()

    # --- protocol ---

    def _send(self, method: str, path: str, deadline: float, **kw: Any) -> dict[str, Any]:
        wait = 0.1
        while True:
            try:
                response = self._http.request(method, path, **kw)
            except httpx.TimeoutException as e:
                raise SourceTimeout("Trino did not answer in time") from e
            except httpx.HTTPError as e:
                raise SourceUnavailable("could not reach Trino", retry_after=10) from e
            # The protocol asks clients to try these again.
            if response.status_code not in (429, 502, 503, 504):
                break
            if time.monotonic() + wait > deadline:
                raise SourceUnavailable("Trino is busy or starting", retry_after=30)
            time.sleep(wait)
            wait = min(wait * 2, 2)
        if response.status_code in (401, 403):
            raise SourceDenied("Trino refused the configured account")
        try:
            body = response.json() if response.status_code == 200 else None
        except ValueError:
            body = None
        if not isinstance(body, dict):
            raise SourceError(f"Trino gave an unexpected answer (HTTP {response.status_code})")
        return body

    def _query(self, text: str, limits: Limits, most: int | None = None, schema: str | None = None) -> Result:
        """Run one statement. Trino refuses a text that holds more than one."""
        deadline = time.monotonic() + limits.timeout_seconds
        headers = {"X-Trino-Schema": schema} if schema else None
        columns: list[dict[str, Any]] = []
        rows: list[list[Any]] = []
        following = None
        try:
            page = self._send("POST", "/v1/statement", deadline, content=text.encode(), headers=headers)
            while True:
                # Only the path is used, so credentials never go to another host.
                following = httpx.URL(page["nextUri"]).raw_path.decode() if page.get("nextUri") else None
                if page.get("error"):
                    raise TrinoError(page["error"])
                columns = page.get("columns") or columns
                rows += page.get("data") or []
                if following is None or (most is not None and len(rows) >= most):
                    return Result(columns, rows, page.get("id", ""))
                if time.monotonic() > deadline:
                    raise SourceTimeout(f"Trino did not finish within {limits.timeout_seconds:g} seconds")
                page = self._send("GET", following, deadline)
        finally:
            if following:  # tell Trino to stop working on it
                try:
                    self._http.delete(following, timeout=5)
                except httpx.HTTPError:
                    pass

    def _run(self, text: str, limits: Limits = SCAN) -> list[list[Any]]:
        try:
            return self._query(text, limits).rows
        except TrinoError as e:
            raise e.translate() from e

    # --- metadata ---

    def check(self) -> dict[str, Any]:
        version = self._run("SELECT version()")[0][0]
        schemas = self._list_schemas()
        warnings = []
        if not schemas:
            warnings.append("This account sees no schemas in the catalog.")
        # These are only checked by Trino, never run.
        attempts = [f"CREATE TABLE {_name(self._catalog, s, 'datyvia_check')} AS SELECT 1 AS x" for s in schemas[:1]]
        for schema, table, *_ in self._list_tables(schemas[0])[:1] if schemas else []:
            attempts.append(f"DELETE FROM {_name(self._catalog, schema, table)}")
        for attempt in attempts:
            try:
                self._query(f"EXPLAIN (TYPE VALIDATE) {attempt}", SCAN)
            except TrinoError:
                continue
            warnings.append("This account can write to the source. Use a read-only account.")
            break
        if self._references(self._query("SELECT 1 FROM system.metadata.catalogs LIMIT 0", SCAN)) is None:
            warnings.append("Trino does not show what a query reads, so views cannot be read through Datyvia.")
        return {"server_version": version, "warnings": warnings}

    def _list_schemas(self) -> list[str]:
        rows = self._run(f"SELECT schema_name FROM {_name(self._catalog, 'information_schema', 'schemata')}")
        found = sorted(r[0] for r in rows if r[0] not in ("information_schema", "system"))
        if missing := sorted(set(self._schemas) - set(found)):
            raise SourceError(f"these schemas were not found: {', '.join(missing)}")
        return self._schemas or found

    def _list_tables(self, schema: str) -> list[list[Any]]:
        return self._run("SELECT table_schema, table_name, table_type FROM "
                         f"{_name(self._catalog, 'information_schema', 'tables')} WHERE table_schema = {_text(schema)}"
                         " ORDER BY table_type, table_name")

    def _materialized(self, schema: str) -> dict[str, str]:
        rows = self._run("SELECT name, definition FROM system.metadata.materialized_views"
                         f" WHERE catalog_name = {_text(self._catalog)} AND schema_name = {_text(schema)}")
        return {name: definition for name, definition in rows}

    def discover(self, cursor: str | None) -> DiscoveryPage:
        """One page per schema."""
        schema = next((s for s in sorted(self._list_schemas()) if s > (cursor or "")), None)
        if schema is None:
            return DiscoveryPage(assets=[])
        here = f"= {_text(self._catalog)}"
        kinds = self._run(f"SELECT connector_name FROM system.metadata.catalogs WHERE catalog_name {here}")
        connector = kinds[0][0] if kinds else None
        tables, materialized = self._list_tables(schema), self._materialized(schema)
        comments = {n: c for n, c in self._run("SELECT table_name, comment FROM system.metadata.table_comments"
                                               f" WHERE catalog_name {here} AND schema_name = {_text(schema)}") if c}
        columns = defaultdict(list)
        for table, name, native, nullable, note in self._run(
                "SELECT table_name, column_name, type_name, is_nullable, remarks FROM system.jdbc.columns"
                f" WHERE table_cat {here} AND table_schem = {_text(schema)} ORDER BY table_name, ordinal_position"):
            field = {"name": name, "type": _normalize(native), "native_type": native, "nullable": nullable != "NO"}
            columns[table].append({**field, "description": note} if note else field)

        def describe(row: list[Any]) -> AssetDescriptor:
            _, name, type_ = row
            if not columns[name]:
                # Trino leaves out the columns of tables it cannot open. Half a description must not pass as whole.
                raise SourceError(f"Trino cannot describe {schema}.{name}. Repair or drop it, or list the other schemas"
                                  " in the 'schemas' setting.")
            view = type_ == "VIEW" or name in materialized
            asset = AssetDescriptor(kind="view" if view else "table", path=[schema, name],
                                    facets={"schema": {"origin": "declared", "fields": columns[name]}})
            problem = self._problem(asset, materialized.get(name)) if view else self._try(asset)
            asset.native_properties = {"readable": problem is None, **({"problem": problem} if problem else {}),
                                       **({"comment": comments[name]} if name in comments else {}),
                                       **({"connector": connector} if connector else {})}
            if _is_iceberg(asset) and problem is None:
                facts = self._facts(asset, SCAN)
                asset.native_id = _identity(facts)
                if (rows := facts.get("rows") or "").isdecimal():
                    asset.facets["statistics"] = {"estimated_rows": int(rows)}
            return asset

        with ThreadPoolExecutor(SCAN_THREADS) as pool:
            assets = list(pool.map(describe, tables))
        return DiscoveryPage(assets=[AssetDescriptor(kind="container", path=[schema]), *assets], next_cursor=schema)

    def _facts(self, asset: AssetDescriptor, limits: Limits) -> dict[str, str]:
        """Location, current snapshot and row count of an Iceberg table."""
        schema, name = asset.path
        properties = _name(self._catalog, schema, f"{name}$properties")
        return dict(self._run(
            f"SELECT key, value FROM {properties} WHERE key IN ('location', 'current-snapshot-id') UNION ALL"
            f" SELECT 'rows', element_at(summary, 'total-records') FROM {_name(self._catalog, schema, f'{name}$snapshots')}"
            f" WHERE snapshot_id = (SELECT CAST(value AS bigint) FROM {properties} WHERE key = 'current-snapshot-id')",
            limits))

    # --- views ---

    def _try(self, asset: AssetDescriptor) -> str | None:
        """Ask for no rows, and return why that fails."""
        try:
            self._query(f"SELECT * FROM {self._table(asset)} LIMIT 0", SCAN)
        except TrinoError as e:
            if e.type != "USER_ERROR":  # may pass, so the scan must not record it
                raise e.translate() from e
            return e.name
        return None

    def _problem(self, view: AssetDescriptor, definition: str | None) -> str | None:
        problem = self._try(view)
        if problem is None and self._sources(view, definition) is None:
            # Nobody could tell whether it shows sensitive data.
            problem = "SOURCES_UNKNOWN"
        return problem

    def _sources(self, view: AssetDescriptor, definition: str | None) -> list[list[str]] | None:
        """What a view reads directly, or None if Trino does not tell."""
        schema, name = view.path
        # A fresh materialized view is read like a table, so its definition is asked instead.
        text = self._table(view) if definition is None else f"(\n{definition}\n)"
        try:
            references = self._references(self._query(f"SELECT * FROM {text} LIMIT 0", SCAN, schema=schema))
        except TrinoError as e:
            if e.type != "USER_ERROR":
                raise e.translate() from e
            return None
        if references is None:
            return None
        parents = [] if definition is not None else [[self._catalog, schema, name]]
        found = {(r["schema"], r["table"]) for r in references if r["catalog"] == self._catalog
                 and [[c.get("catalogName"), c.get("schemaName"), c.get("viewName")] for c in r["referenceChain"]] == parents}
        return [list(f) for f in sorted(found - {(schema, name)})]

    def _references(self, result: Result) -> list[dict[str, Any]] | None:
        """The tables and views a finished query went through, from Trino's own record of it."""
        try:
            tables = self._send("GET", f"/v1/query/{result.query_id}", time.monotonic() + 10).get("referencedTables")
        except (SourceDenied, SourceError):
            return None
        wanted = {"catalog", "schema", "table", "referenceChain"}
        return tables if tables and all(wanted <= set(t) for t in tables) else None

    def extract_lineage(self) -> list[LineagePair]:
        jobs: list[tuple[AssetDescriptor, str | None]] = []
        for schema in self._list_schemas():
            materialized = self._materialized(schema)
            jobs += [(AssetDescriptor(kind="view", path=[schema, name]), materialized.get(name))
                     for _, name, type_ in self._list_tables(schema) if type_ == "VIEW" or name in materialized]
        with ThreadPoolExecutor(SCAN_THREADS) as pool:
            found = pool.map(lambda job: self._sources(*job), jobs)
            return [LineagePair(upstream=up, downstream=view.path) for (view, _), ups in zip(jobs, found) for up in ups or []]

    # --- data ---

    def _table(self, asset: AssetDescriptor) -> str:
        return _name(self._catalog, *asset.path)

    def _fetch(self, asset: AssetDescriptor, text: str, limits: Limits) -> Result:
        """Run a query, then make sure a sensitive table is still the one cataloged."""
        try:
            result = self._query(text, limits)
        except TrinoError as e:
            raise e.translate() from e
        if isinstance(asset, ResolvedAsset) and asset.verify_identity and asset.native_id:
            if _identity(self._facts(asset, limits)) != asset.native_id:
                raise StaleMetadata(f"'{asset.name}' was replaced in the source since the last scan. Rescan the source.",
                                    details={"reason": "source_changed"})
        return result

    def read(self, asset: AssetDescriptor, req: ReadRequest, limits: Limits) -> ResultPage:
        columns = _columns(asset, req.fields)
        # Putting a whole table in order is slow, so only callers who ask for an order get pages.
        paged = bool(req.sort) and _is_iceberg(asset) and all(c["type"] in SORTABLE for c in columns)
        snapshot, offset = None, 0
        if req.cursor:
            snapshot, offset = json.loads(req.cursor)
        elif paged:
            snapshot = self._facts(asset, limits).get("current-snapshot-id")
        order = [f"{_name(s.field)} {s.direction.upper()} NULLS LAST" for s in req.sort]
        if paged:
            order += [f"{_name(c['name'])} NULLS LAST" for c in columns if c["name"] not in {s.field for s in req.sort}]
        version = f" FOR VERSION AS OF BIGINT '{int(snapshot)}'" if snapshot else ""
        result = self._fetch(asset, f"SELECT {_list(columns)} FROM {self._table(asset)}{version}"
                             f"{_where(asset, req.conditions())}{' ORDER BY ' + ', '.join(order) if order else ''}"
                             f" OFFSET {offset} LIMIT {req.limit + 1}", limits)
        more = len(result.rows) > req.limit
        page = _page(result, req.limit)
        if more and snapshot:
            page.next_cursor = json.dumps([snapshot, offset + req.limit])
        elif more:
            page.truncated = True
            if _is_iceberg(asset):
                page.notes["paging"] = "sort by a field, and leave out nested fields, to get pages"
        return page

    def sample(self, asset: AssetDescriptor, req: SampleRequest, limits: Limits) -> ResultPage:
        result = self._fetch(asset, f"SELECT * FROM (SELECT {_list(_columns(asset, req.fields))} FROM {self._table(asset)}"
                             f" LIMIT {SAMPLE_WINDOW}) ORDER BY random() LIMIT {req.limit}", limits)
        page = _page(result, req.limit)
        page.notes = {"method": f"random rows from {SAMPLE_WINDOW} that Trino read first"}
        return page

    def profile(self, asset: AssetDescriptor, req: ProfileRequest, limits: Limits) -> ResultPage:
        columns = _columns(asset, req.fields)
        parts = ["count(*)"]
        for i, c in enumerate(columns):
            parts.append(f"count(c{i})")
            parts += [f"count(DISTINCT c{i})", f"min(c{i})", f"max(c{i})"] if c["type"] in ORDERED else ["NULL"] * 3
        inner = ", ".join(f"{_name(c['name'])} AS c{i}" for i, c in enumerate(columns))
        result = self._fetch(asset, f"SELECT {', '.join(parts)} FROM (SELECT {inner} FROM {self._table(asset)}"
                             f" LIMIT {PROFILE_WINDOW})", limits)
        total, *stats = result.rows[0]
        rows = []
        for i, c in enumerate(columns):
            count, distinct, *ends = stats[i * 4:i * 4 + 4]
            shown = [_decode(v, result.columns[i * 4 + 3 + n]["typeSignature"]) for n, v in enumerate(ends)]
            rows.append([c["name"], total - count, distinct, *(None if v is None else str(encode(v, c["type"])) for v in shown)])
        fields = [ResultField(name=n, type=t) for n, t in (
            ("field", "string"), ("nulls", "int32"), ("distinct", "int32"), ("min", "string"), ("max", "string"))]
        return ResultPage(fields=fields, rows=rows, notes={"rows_profiled": total, "exact": total < PROFILE_WINDOW})

    def native_query(self, req: NativeQueryRequest, limits: Limits) -> ResultPage:
        # In Trino, a statement that starts with one of these can only read.
        text = req.query.strip().rstrip(";")
        start = re.match(r"\w*", text[LEADING.match(text).end():]).group().lower()
        if start not in ("select", "with", "values", "table"):
            raise InvalidRequest("only a query that starts with SELECT, WITH, VALUES or TABLE is accepted")
        try:
            result = self._query(text, limits, most=req.limit + 1)
        except TrinoError as e:
            raise e.translate(native=True) from e
        page = _page(result, req.limit)
        page.truncated = len(result.rows) > req.limit
        return page


def _names(text: str) -> list[str]:
    return [n.strip() for n in text.split(",") if n.strip()]


def _name(*parts: str) -> str:
    return ".".join('"' + p.replace('"', '""') + '"' for p in parts)


def _text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _is_iceberg(asset: AssetDescriptor) -> bool:
    return asset.kind == "table" and asset.native_properties.get("connector") == "iceberg"


def _identity(facts: dict[str, str]) -> str | None:
    """Every table gets its own location, which a rename keeps. It is hashed,
    because everyone who may browse the asset can see its native ID."""
    location = facts.get("location")
    return "location:" + hashlib.sha256(location.encode()).hexdigest()[:32] if location else None


def _base(native: str) -> str:
    """`timestamp(6) with time zone` is a `timestamp with time zone`."""
    name = native.split("(")[0].strip().lower()
    return f"{name} with time zone" if name in ("timestamp", "time") and native.endswith("with time zone") else name


def _normalize(native: str) -> str:
    return TYPES.get(_base(native), "other")


def _columns(asset: AssetDescriptor, wanted: list[str] | None) -> list[dict[str, Any]]:
    declared = asset.schema_fields() or []
    by_name = {f["name"]: f for f in declared}
    columns = declared if wanted is None else [by_name[w] for w in wanted]
    if not columns:
        raise UnsupportedCapability(f"'{asset.name}' has no fields to read")
    return columns


def _list(columns: list[dict[str, Any]]) -> str:
    return ", ".join(_name(c["name"]) for c in columns)


def _where(asset: AssetDescriptor, conditions: list[Condition]) -> str:
    native = {f["name"]: f["native_type"] for f in asset.schema_fields() or []}
    parts = []
    for c in conditions:
        name = _name(c.field)
        if c.op == "is_null":
            parts.append(f"{name} IS {'NOT ' if c.value is False else ''}NULL")
        elif c.op == "in":
            parts.append(f"{name} IN ({', '.join(_literal(v, c.field, native[c.field]) for v in c.value)})")
        else:
            parts.append(f"{name} {OPERATORS[c.op]} {_literal(c.value, c.field, native[c.field])}")
    return " WHERE " + " AND ".join(parts) if parts else ""


def _literal(value: Any, field: str, native: str) -> str:
    """A value exactly as given. A cast to the column's type would round or cut
    it, and then match rows it does not equal."""
    base, text = _base(native), str(value)
    if isinstance(value, bool) != (base == "boolean") and not (base == "boolean" and text.lower() in ("true", "false")):
        base = ""
    try:
        match TYPES.get(base):
            case "string":
                return _text(text)
            case "boolean":
                return text.lower()
            case "int32" | "int64" if INTEGER.fullmatch(text):
                return text
            case "decimal" if (number := Decimal(text)).is_finite() and number.adjusted() < 40 and number.as_tuple()[2] > -40:
                return f"DECIMAL '{number:f}'"
            case "float64":
                number = float(text)
                return f"{base.upper()} '{number!r}'" if math.isfinite(number) else f"CAST('{number}' AS {base})"
            case "date":
                return f"DATE '{dt.date.fromisoformat(text)}'"
            case "time" if CLOCK.fullmatch(text):
                return f"TIME '{text}'"
            case "uuid":
                return f"UUID '{UUID(text)}'"
            case "timestamp" | "timestamptz" as kind if found := MOMENT.fullmatch(text):
                day, clock, zone = found.groups()
                if kind == "timestamptz":
                    return f"TIMESTAMP '{day} {clock or '00:00'} {'+00:00' if zone in (None, 'Z') else zone}'"
                if zone is None:
                    return f"TIMESTAMP '{day} {clock or '00:00'}'"
    except (ValueError, InvalidOperation):
        pass
    raise InvalidRequest(f"a filter on '{field}' ({native}) does not accept this value")


def _page(result: Result, most: int) -> ResultPage:
    fields = [ResultField(name=c["name"], type=_normalize(c["type"])) for c in result.columns]
    return ResultPage(fields=fields, rows=[
        [encode(_decode(v, c["typeSignature"]), f.type) for v, c, f in zip(row, result.columns, fields)]
        for row in result.rows[:most]])


def _decode(value: Any, signature: dict[str, Any]) -> Any:
    """Turn Trino's JSON form into a plain value. Rows arrive as lists, for example."""
    kind, inner = signature["rawType"], [a["value"] for a in signature.get("arguments", [])]
    if value is None:
        return None
    if kind in ("double", "real"):
        return float(value)
    if kind == "json":
        return json.loads(value)
    if kind == "array":
        return [_decode(v, inner[0]) for v in value]
    if kind == "map":
        return {k: _decode(v, inner[1]) for k, v in value.items()}
    if kind == "row":
        names = [(i.get("fieldName") or {}).get("name") for i in inner]
        values = [_decode(v, i["typeSignature"]) for v, i in zip(value, inner)]
        return dict(zip(names, values)) if all(names) and len(set(names)) == len(names) else values
    if kind.startswith("timestamp"):
        return _moment(value, kind.endswith("with time zone"))
    return value


def _moment(text: str, zoned: bool) -> str:
    """ISO 8601 with every digit Trino gave, but without a fraction of zeros."""
    day, clock, *zone = text.split(" ")
    clock = re.sub(r"\.0+$", "", clock)
    if not zoned:
        return f"{day}T{clock}"
    offset = "+00:00" if zone[0] == "UTC" else zone[0]
    if offset[0] not in "+-":
        # A named zone. Trino does not say which of two repeated hours it means, so the earlier one is taken.
        local = dt.datetime.fromisoformat(f"{day}T{clock[:8]}").replace(tzinfo=ZoneInfo(offset))
        offset = local.isoformat()[19:]
    return f"{day}T{clock}{offset}"
