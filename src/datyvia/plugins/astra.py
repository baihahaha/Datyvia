"""Astra DB plug-in, using the Data API. Sends only find and list commands."""

from __future__ import annotations

import json
from decimal import Decimal, InvalidOperation
from typing import Any

import httpx

from ..core.errors import (InvalidRequest, LimitExceeded, SourceDenied, SourceError, SourceTimeout, SourceUnavailable,
                           StaleMetadata)
from ..core.models import (AssetDescriptor, Capabilities, Condition, DiscoveryPage, Limits, OperationCapability,
                           ReadRequest, ResultField, ResultPage, RetrieveRequest, SampleRequest, SearchRequest)
from ..core.plugin import Manifest, Plugin, Session
from ..core.values import encode

OPERATORS = {"eq": "$eq", "gt": "$gt", "gte": "$gte", "lt": "$lt", "lte": "$lte", "in": "$in"}
TYPES = {
    "text": "string", "ascii": "string", "int": "int32", "smallint": "int32", "tinyint": "int32",
    "bigint": "int64", "counter": "int64", "varint": "decimal", "decimal": "decimal", "float": "float64",
    "double": "float64", "boolean": "boolean", "timestamp": "timestamptz", "date": "date", "time": "time",
    "uuid": "uuid", "timeuuid": "uuid", "blob": "binary", "list": "array", "set": "array", "map": "json",
    "vector": "vector",
}
MAX_SEARCH = 1000


class AstraPlugin(Plugin):
    manifest = Manifest(
        name="astra", version="0.1.0", contract_version=3, description="Astra DB collections and tables",
        secrets={"endpoint": "Data API endpoint, starting with https://", "token": "Application token"},
        native_properties={"lexical": "Whether keyword search is enabled", "partition_key": "Partition key columns"},
        capabilities={
            "read": OperationCapability(filter_operators=list(OPERATORS), pagination=True),
            "search": OperationCapability(modes=["vector", "keyword"], query_input=["vector", "text"],
                                          filter_operators=list(OPERATORS), max_results=MAX_SEARCH),
            "retrieve": OperationCapability(), "sample": OperationCapability(),
        })

    def target(self, config: dict[str, Any], secrets: dict[str, str]) -> Any:
        return secrets["endpoint"].rstrip("/").lower()

    def connect(self, config: dict[str, Any], secrets: dict[str, str]) -> Session:
        if not secrets["endpoint"].startswith("https://"):
            raise InvalidRequest("the Astra endpoint must start with https://")
        return AstraSession(secrets["endpoint"], secrets["token"])

    def capabilities(self, asset: AssetDescriptor) -> Capabilities:
        if asset.kind not in ("table", "collection"):
            return {}
        caps = {k: v for k, v in self.manifest.capabilities.items() if k != "search"}
        vector = asset.facets.get("vector")
        modes = (["vector"] if vector else []) + (["keyword"] if asset.native_properties.get("lexical") else [])
        if modes:
            caps["search"] = self.manifest.capabilities["search"].model_copy(update={
                "modes": modes,
                "query_input": ["vector", "text"] if (vector or {}).get("embedding_service") else ["vector"],
                "vector_dimension": (vector or {}).get("dimension"), "metric": (vector or {}).get("metric")})
        return caps


class AstraSession(Session):
    def __init__(self, endpoint: str, token: str):
        self._http = httpx.Client(base_url=endpoint.rstrip("/") + "/api/json/v1", headers={"Token": token})

    def close(self) -> None:
        self._http.close()

    def _call(self, path: str, command: dict[str, Any], timeout: float = 30) -> dict[str, Any]:
        try:
            response = self._http.post(path, json=command, timeout=timeout)
        except httpx.TimeoutException as e:
            raise SourceTimeout(f"Astra DB did not answer within {timeout:g} seconds") from e
        except httpx.HTTPError as e:
            raise SourceUnavailable("could not reach Astra DB", retry_after=30) from e
        if response.status_code == 503:
            raise SourceUnavailable("Astra DB is hibernated or resuming; this can take a few minutes", retry_after=60)
        if response.status_code == 429:
            raise LimitExceeded("Astra DB rate limit reached", retry_after=30)
        try:
            body = json.loads(response.text, parse_float=Decimal)  # keeps decimals exact
        except ValueError as e:
            raise SourceError(f"Astra DB returned HTTP {response.status_code} without JSON") from e
        if errors := body.get("errors"):
            code = errors[0].get("errorCode", "")
            text = f"Astra DB {code}: {errors[0].get('message', '').splitlines()[0] if errors[0].get('message') else ''}"
            if "UNAUTHORIZED" in code or "AUTHENTICATION" in code or response.status_code in (401, 403):
                raise SourceDenied("the Astra DB token configured for this source may not do this")
            if code in ("UNKNOWN_COLLECTION_OR_TABLE", "UNKNOWN_TABLE_COLUMNS", "KEYSPACE_DOES_NOT_EXIST"):
                raise StaleMetadata(f"{text}. Rescan the source.", details={"reason": "source_changed"})
            if errors[0].get("family") == "SERVER":
                raise SourceError(text)
            raise InvalidRequest(text)
        if response.status_code >= 400:
            raise SourceError(f"Astra DB returned HTTP {response.status_code}")
        return body

    # --- metadata ---

    def _keyspaces(self) -> list[str]:
        return sorted(self._call("", {"findKeyspaces": {}})["status"]["keyspaces"])

    def check(self) -> dict[str, Any]:
        return {"keyspaces": len(self._keyspaces()),
                "warnings": ["Astra DB does not report token permissions. Make sure this token is read-only."]}

    def discover(self, cursor: str | None) -> DiscoveryPage:
        """One page per keyspace."""
        remaining = [k for k in self._keyspaces() if cursor is None or k > cursor]
        if not remaining:
            return DiscoveryPage(assets=[])
        keyspace = remaining[0]
        explain = {"options": {"explain": True}}
        collections = self._call(f"/{keyspace}", {"findCollections": explain})["status"]["collections"]
        tables = self._call(f"/{keyspace}", {"listTables": explain})["status"]["tables"]
        assets = [AssetDescriptor(kind="container", path=[keyspace])]
        assets += [_collection(keyspace, c) for c in collections]
        assets += [_table(keyspace, t) for t in tables]
        return DiscoveryPage(assets=assets, next_cursor=keyspace if len(remaining) > 1 else None)

    # --- data ---

    def read(self, asset: AssetDescriptor, req: ReadRequest, limits: Limits) -> ResultPage:
        """Astra chooses its own page size, so a cursor holds Astra's page
        position plus how many rows of that page were already returned."""
        state, skip = json.loads(req.cursor) if req.cursor else (None, 0)
        docs: list[dict[str, Any]] = []
        warnings: set[str] = set()
        while True:
            options = {"pageState": state} if state else {}
            body = self._find(asset, req.fields, _filter(asset, req.conditions()), None, options, limits)
            warnings |= _warnings(body)
            batch = body["data"]["documents"][skip:]
            following = body["data"].get("nextPageState")
            room = req.limit - len(docs)
            docs += batch[:room]
            if len(batch) > room:
                cursor = json.dumps([state, skip + room])
                break
            if len(docs) == req.limit or not following:
                cursor = json.dumps([following, 0]) if following else None
                break
            state, skip = following, 0
        page = _page(asset, req.fields, docs)
        page.next_cursor = cursor
        if "MISSING_INDEX" in warnings:
            page.notes["warning"] = "This filter has no index in Astra DB, so it may be slow on large tables."
        return page

    def search(self, asset: AssetDescriptor, req: SearchRequest, limits: Limits) -> ResultPage:
        options: dict[str, Any] = {"limit": req.limit}
        if req.mode == "keyword":
            sort: dict[str, Any] = {"$lexical": req.text}
        else:
            sort = {"$vector": req.vector} if req.vector is not None else {"$vectorize": req.text}
            options["includeSimilarity"] = True
        body = self._find(asset, req.fields, _filter(asset, req.conditions()), sort, options, limits)
        docs = body["data"]["documents"]
        scores = [encode(d.pop("$similarity", None), "float64") for d in docs]
        page = _page(asset, req.fields, docs)
        page.fields.append(ResultField(name="_score", type="float64"))
        for row, score in zip(page.rows, scores):
            row.append(score)
        if req.mode == "keyword":
            page.notes["score"] = "Astra DB ranks keyword results but does not return a score."
        return page

    def retrieve(self, asset: AssetDescriptor, req: RetrieveRequest, limits: Limits) -> ResultPage:
        conditions = [Condition(field=k, op="eq", value=v) for k, v in req.key.items()]
        body = self._find(asset, req.fields, _filter(asset, conditions), None, {"limit": 1}, limits)
        return _page(asset, req.fields, body["data"]["documents"])

    def sample(self, asset: AssetDescriptor, req: SampleRequest, limits: Limits) -> ResultPage:
        page = self.read(asset, ReadRequest(fields=req.fields, limit=req.limit), limits)
        page.next_cursor = None
        page.notes = {"method": "first rows returned by Astra DB, not random"}
        return page

    def _find(self, asset: AssetDescriptor, fields: list[str] | None, filter_: dict[str, Any],
              sort: dict[str, Any] | None, options: dict[str, Any], limits: Limits) -> dict[str, Any]:
        find: dict[str, Any] = {"filter": filter_, "options": options}
        if sort:
            find["sort"] = sort
        if fields:
            find["projection"] = {f: 1 for f in fields}
        return self._call("/" + "/".join(asset.path), {"find": find}, limits.timeout_seconds)


def _collection(keyspace: str, info: dict[str, Any]) -> AssetDescriptor:
    options = info.get("options", {})
    facets: dict[str, Any] = {"constraints": {"primary_key": ["_id"]}}
    if vector := options.get("vector"):
        service = vector.get("service")
        facets["vector"] = {"dimension": vector.get("dimension"), "metric": vector.get("metric"),
                            "embedding_service": f"{service['provider']}/{service['modelName']}" if service else None}
    return AssetDescriptor(kind="collection", path=[keyspace, info["name"]], facets=facets,
                           native_properties={"lexical": bool(options.get("lexical", {}).get("enabled"))})


def _table(keyspace: str, info: dict[str, Any]) -> AssetDescriptor:
    definition = info["definition"]
    key = definition["primaryKey"]
    if isinstance(key, str):
        key = {"partitionBy": [key]}
    primary = [*key["partitionBy"], *key.get("partitionSort", {})]
    fields = []
    for name, column in definition["columns"].items():
        native = column["type"]
        inner = ", ".join(str(column[k]) for k in ("keyType", "valueType") if k in column)
        fields.append({"name": name, "type": TYPES.get(native, "other"),
                       "native_type": f"{native}<{inner}>" if inner else native, "nullable": name not in primary})
    return AssetDescriptor(kind="table", path=[keyspace, info["name"]], facets={
        "schema": {"origin": "declared", "fields": fields}, "constraints": {"primary_key": primary}},
        native_properties={"partition_key": key["partitionBy"]})


def _filter(asset: AssetDescriptor, conditions: list[Condition]) -> dict[str, Any]:
    types = {f["name"]: f["type"] for f in asset.schema_fields() or []}
    result: dict[str, dict[str, Any]] = {}
    for c in conditions:
        convert = lambda v: _to_json(v, types.get(c.field), c.field)
        value = [convert(v) for v in c.value] if c.op == "in" else convert(c.value)
        ops = result.setdefault(c.field, {})
        if OPERATORS[c.op] in ops:
            raise InvalidRequest(f"'{c.op}' is used twice on {c.field}")
        ops[OPERATORS[c.op]] = value
    return result


def _to_json(value: Any, type_: str | None, field: str) -> Any:
    """Astra wants JSON numbers where Datyvia uses strings for exact values."""
    if type_ not in ("int32", "int64", "decimal", "float64") or isinstance(value, bool):
        return value
    try:
        number = Decimal(str(value))
        if type_ in ("int32", "int64"):
            if number != number.to_integral_value():
                raise InvalidRequest(f"{field} needs a whole number")
            return int(number)
        if type_ == "decimal" and Decimal(repr(float(number))) != number:
            raise InvalidRequest(f"the value for {field} has more digits than this connector can send exactly")
        return float(number)
    except (InvalidOperation, OverflowError, ValueError) as e:
        raise InvalidRequest(f"{field} needs a number") from e


def _warnings(body: dict[str, Any]) -> set[str]:
    return {w.get("errorCode", "") for w in body.get("status", {}).get("warnings", []) if isinstance(w, dict)}


def _page(asset: AssetDescriptor, wanted: list[str] | None, docs: list[dict[str, Any]]) -> ResultPage:
    declared = asset.schema_fields()
    if declared is not None:
        types = {f["name"]: f["type"] for f in declared}
        names = wanted or list(types)
        return ResultPage(fields=[ResultField(name=n, type=types[n]) for n in names],
                          rows=[[encode(d.get(n), types[n]) for n in names] for d in docs])
    if wanted:
        return ResultPage(fields=[ResultField(name=n, type="json") for n in wanted],
                          rows=[[encode(_dig(d, n), "json") for n in wanted] for d in docs])
    # No declared schema, so each document stays whole instead of guessing columns.
    return ResultPage(fields=[ResultField(name="_id", type="json"), ResultField(name="document", type="json")],
                      rows=[[encode(d.get("_id"), "json"),
                             encode({k: v for k, v in d.items() if k != "_id"}, "json")] for d in docs])


def _dig(doc: Any, dotted: str) -> Any:
    if isinstance(doc, dict) and dotted in doc:
        return doc[dotted]
    for part in dotted.split("."):
        doc = doc.get(part) if isinstance(doc, dict) else None
    return doc
