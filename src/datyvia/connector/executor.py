"""The Data Connector: authorizes, validates, runs, limits and audits operations."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import threading
import time
from typing import Any, Callable

from ..catalog.service import Catalog, SourceRef
from ..core.errors import (DatyviaError, InvalidRequest, NotFound, PermissionDenied, SourceError,
                           StaleMetadata, UnsupportedCapability)
from ..core.models import (AssetDescriptor, AssetVersion, Capabilities, Condition, Limits, LineagePair, NativeQueryRequest,
                           ProfileRequest, ReadRequest, ResolvedAsset, ResultPage, RetrieveRequest, SampleRequest,
                           SearchRequest, narrow)
from ..core.metadata import validate_scan
from ..core.plugin import Session
from ..platform.audit import Audit
from ..platform.identity import Caller
from ..platform.secrets import SecretStore
from .registry import PluginRegistry


class ConnectionManager:
    """Keeps one session per source and keeps secrets out of error messages."""

    def __init__(self, registry: PluginRegistry, store: SecretStore):
        self._registry = registry
        self._store = store
        self._sessions: dict[str, tuple[Session, list[str]]] = {}
        self._lock = threading.Lock()

    def run(self, source: SourceRef, work: Callable[[Session], Any]) -> Any:
        with self._lock:
            if source.id not in self._sessions:
                values = {k: self._store.resolve(ref) for k, ref in source.secret_refs.items()}
                session = self._registry.get(source.plugin).connect(source.config, values)
                self._sessions[source.id] = (session, list(values.values()))
            session, hidden = self._sessions[source.id]
        try:
            return work(session)
        except DatyviaError as e:
            for value in hidden:
                e.message = e.message.replace(value, "[secret]")
            raise
        except Exception as e:
            # An unexpected message could hold anything, so only its type is shown.
            raise SourceError(f"the {source.plugin} plug-in failed: {type(e).__name__}") from e

    def forget(self, source_id: str) -> None:
        with self._lock:
            entry = self._sessions.pop(source_id, None)
        if entry:
            entry[0].close()

    def close(self) -> None:
        for source_id in list(self._sessions):
            self.forget(source_id)


class Connector:
    def __init__(self, catalog: Catalog, registry: PluginRegistry, store: SecretStore, audit: Audit,
                 signing_key: bytes, limits: Limits | None = None, record_query_text: bool = True):
        self._catalog = catalog
        self.registry = registry
        self.connections = ConnectionManager(registry, store)
        self._audit = audit
        self._key = signing_key
        self._limits = limits or Limits()
        self._record_query_text = record_query_text

    # --- used by the Catalog ---

    def discover(self, source: SourceRef) -> tuple[list[AssetDescriptor], list[LineagePair]]:
        declared = self.registry.get(source.plugin).manifest.native_properties

        def work(session: Session):
            found: list[AssetDescriptor] = []
            cursor = None
            while True:
                page = session.discover(cursor)
                found += page.assets
                cursor = page.next_cursor
                if cursor is None:
                    if problem := validate_scan(found, declared):
                        raise SourceError(f"the {source.plugin} plug-in returned invalid metadata: {problem}")
                    return found, session.extract_lineage()
        return self.connections.run(source, work)

    # --- sources ---

    def validate_registration(self, plugin: str, config: dict[str, Any], secret_refs: dict[str, str]) -> None:
        manifest = self.registry.get(plugin).manifest
        if set(secret_refs) != set(manifest.secrets):
            raise InvalidRequest(f"{plugin} needs exactly these secrets: {', '.join(manifest.secrets)}")
        if extra := set(config) - set(manifest.config):
            raise InvalidRequest(f"{plugin} does not accept these settings: {', '.join(sorted(extra))}")
        for ref in secret_refs.values():
            SecretStore.validate(ref)

    def check(self, source: SourceRef) -> dict[str, Any]:
        return self.connections.run(source, lambda s: s.check())

    # --- capabilities ---

    def _capabilities(self, source: SourceRef, asset: ResolvedAsset) -> Capabilities:
        if asset.status != "active":
            return {}
        plugin = self.registry.get(source.plugin)
        return narrow(plugin.manifest.capabilities, plugin.capabilities(asset))

    def capabilities(self, caller: Caller, asset_id: str) -> Capabilities:
        source, asset = self._catalog.resolve_and_authorize(caller, "BROWSE", asset_id)
        return self._capabilities(source, asset)

    # --- data operations ---

    def read(self, caller: Caller, asset_id: str, req: ReadRequest) -> ResultPage:
        def work(session: Session, asset: ResolvedAsset) -> ResultPage:
            # A cursor from before a rebuild or schema change must not continue.
            binding = _digest([caller.id, asset_id, asset.generation, asset.schema_version,
                               req.model_dump(exclude={"cursor"})])
            inner = req.model_copy(update={"cursor": self._open(req.cursor, binding)})
            page = session.read(asset, inner, self._limits)
            if page.next_cursor:
                page.next_cursor = self._seal(page.next_cursor, binding)
            return page
        return self._run(caller, "read", asset_id, req, work)

    def search(self, caller: Caller, asset_id: str, req: SearchRequest) -> ResultPage:
        return self._run(caller, "search", asset_id, req, lambda s, a: s.search(a, req, self._limits))

    def retrieve(self, caller: Caller, asset_id: str, req: RetrieveRequest) -> ResultPage:
        return self._run(caller, "retrieve", asset_id, req, lambda s, a: s.retrieve(a, req, self._limits))

    def sample(self, caller: Caller, asset_id: str, req: SampleRequest) -> ResultPage:
        return self._run(caller, "sample", asset_id, req, lambda s, a: s.sample(a, req, self._limits))

    def profile(self, caller: Caller, asset_id: str, req: ProfileRequest) -> ResultPage:
        def work(session: Session, asset: ResolvedAsset) -> ResultPage:
            page = session.profile(asset, req, self._limits)
            if req.fields is None:  # keep only complete profiles
                self._catalog.save_profile(asset, page.model_dump(include={"fields", "rows", "notes"}))
            return page
        return self._run(caller, "profile", asset_id, req, work)

    def native_query(self, caller: Caller, source_id: str, req: NativeQueryRequest) -> ResultPage:
        detail = {"query_sha256": hashlib.sha256(req.query.encode()).hexdigest(), "limit": req.limit}
        if self._record_query_text:
            detail["query"] = req.query

        def prepare():
            source = self._catalog.authorize_source(caller, "NATIVE_QUERY", source_id)
            if "native_query" not in self.registry.get(source.plugin).manifest.capabilities:
                raise UnsupportedCapability(f"{source.plugin} has no native query language in Datyvia")
            return source, source.name, lambda s: s.native_query(req, self._limits)
        return self._audited(caller, "native_query", source_id, detail, prepare)

    def _run(self, caller: Caller, operation: str, asset_id: str, req: Any,
             work: Callable[[Session, ResolvedAsset], ResultPage]) -> ResultPage:
        detail = _describe(req)

        def prepare():
            source, asset = self._catalog.resolve_and_authorize(caller, "READ", asset_id)
            version = {"generation": asset.generation, "schema_version": asset.schema_version}
            detail.update(version)
            if asset.status != "active":
                raise StaleMetadata(f"'{asset.name}' was not found in the source by the last scan."
                                    " Its data cannot be used until a scan finds it again.",
                                    details={"reason": "missing", **version})
            _require_version(req, asset, version)
            _validate(operation, req, asset, self._capabilities(source, asset))

            def versioned(session: Session) -> ResultPage:
                page = work(session, asset)
                page.asset_version = AssetVersion(**version)
                return page
            return source, "/".join([source.name, *asset.path]), versioned
        return self._audited(caller, operation, asset_id, detail, prepare)

    def _audited(self, caller: Caller, operation: str, target_id: str, detail: dict[str, Any],
                 prepare: Callable[[], tuple[SourceRef, str, Callable[[Session], ResultPage]]]) -> ResultPage:
        request_id = "req_" + secrets.token_hex(8)
        try:
            source, name, work = prepare()
        except DatyviaError as e:
            phase = "denied" if isinstance(e, (PermissionDenied, NotFound)) else "rejected"
            self._audit.write(phase, request_id, caller, operation, target_id, None, error=e.code, **detail)
            raise
        # If this write fails, it raises and the source is never contacted.
        self._audit.write("start", request_id, caller, operation, target_id, name, **detail)
        started = time.monotonic()
        outcome: dict[str, Any] = {"status": "error", "error": "SOURCE_ERROR"}
        try:
            page = self.connections.run(source, work)
            outcome = {"status": "ok", "rows": len(page.rows)}
            return page
        except DatyviaError as e:
            outcome["error"] = e.code
            raise
        finally:
            outcome["duration_ms"] = round((time.monotonic() - started) * 1000)
            self._audit.write("outcome", request_id, caller, operation, target_id, name, **outcome)

    # --- cursors: signed, and tied to one caller and one request ---

    def _seal(self, inner: str, binding: str) -> str:
        body = json.dumps([inner, binding]).encode()
        return base64.urlsafe_b64encode(hmac.digest(self._key, body, "sha256") + body).decode()

    def _open(self, cursor: str | None, binding: str) -> str | None:
        if cursor is None:
            return None
        try:
            raw = base64.urlsafe_b64decode(cursor)
            if hmac.compare_digest(raw[:32], hmac.digest(self._key, raw[32:], "sha256")):
                inner, bound = json.loads(raw[32:])
                if bound == binding:
                    return inner
        except ValueError:
            pass
        raise InvalidRequest("the cursor is not valid for this caller, request and asset version")


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def _describe(req: Any) -> dict[str, Any]:
    """Audit detail. Names fields and operators, never the values."""
    detail: dict[str, Any] = {}
    if getattr(req, "fields", None) is not None:
        detail["fields"] = req.fields
    if hasattr(req, "conditions"):
        detail["filter"] = [f"{c.field} {c.op}" for c in req.conditions()]
    for name in ("limit", "mode"):
        if hasattr(req, name):
            detail[name] = getattr(req, name)
    return detail


def _require_version(req: Any, asset: ResolvedAsset, version: dict[str, int]) -> None:
    for name, current in version.items():
        expected = getattr(req, f"expected_{name}")
        if expected is not None and expected != current:
            raise StaleMetadata(f"'{asset.name}' has changed: {name.replace('_', ' ')} {expected} was expected,"
                                f" but it is now {current}.", details={"reason": "version_changed", **version})


def _validate(operation: str, req: Any, asset: AssetDescriptor, caps: Capabilities) -> None:
    """Reject what the asset cannot do before contacting the source."""
    cap = caps.get(operation)
    if cap is None:
        raise UnsupportedCapability(f"'{asset.name}' does not support {operation}."
                                    f" Supported: {', '.join(caps) or 'none'}")
    if req.model_dump().get("fields") == []:
        raise InvalidRequest("fields must name at least one field, or be left out")
    conditions: list[Condition] = req.conditions() if hasattr(req, "conditions") else []
    sort = getattr(req, "sort", [])
    for c in conditions:
        if c.op not in cap.filter_operators:
            raise UnsupportedCapability(f"filter operator '{c.op}' is not supported here."
                                        f" Supported: {', '.join(cap.filter_operators)}")
        if c.op == "in" and (not isinstance(c.value, list) or not c.value):
            raise InvalidRequest("'in' needs a list with at least one value")
        if c.op not in ("in", "is_null") and (c.value is None or isinstance(c.value, (list, dict))):
            raise InvalidRequest(f"'{c.op}' needs a single value")
    if sort and not cap.sort:
        raise UnsupportedCapability("sorting is not supported here")

    declared = asset.schema_fields()
    if declared is not None:
        known = {f["name"] for f in declared}
        used = [*(getattr(req, "fields", None) or []), *(c.field for c in conditions), *(s.field for s in sort)]
        if unknown := sorted(set(used) - known):
            raise InvalidRequest(f"unknown fields: {', '.join(unknown)}")

    if isinstance(req, RetrieveRequest) and set(req.key) != set(asset.primary_key()):
        raise InvalidRequest(f"the key must have exactly these fields: {', '.join(asset.primary_key())}")
    if isinstance(req, SearchRequest):
        _validate_search(req, cap)


def _validate_search(req: SearchRequest, cap: Any) -> None:
    if req.mode not in cap.modes:
        raise UnsupportedCapability(f"search mode '{req.mode}' is not supported. Supported: {', '.join(cap.modes)}")
    if (req.vector is None) == (req.text is None):
        raise InvalidRequest("give either a vector or text, not both")
    if req.mode == "keyword" and req.text is None:
        raise InvalidRequest("keyword search needs text")
    if req.mode == "vector":
        given = "vector" if req.vector is not None else "text"
        if given not in cap.query_input:
            raise UnsupportedCapability("this source cannot create embeddings, so give a vector instead of text")
        if req.vector is not None and cap.vector_dimension and len(req.vector) != cap.vector_dimension:
            raise InvalidRequest(f"the vector has {len(req.vector)} dimensions; this asset needs {cap.vector_dimension}")
    if cap.max_results and req.limit > cap.max_results:
        raise InvalidRequest(f"this asset returns at most {cap.max_results} results")
