"""The Data Connector: authorizes, validates, runs, limits and audits operations."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

from ..catalog.service import Catalog, SourceRef
from ..core.errors import (DatyviaError, InvalidRequest, LimitExceeded, NotFound, PermissionDenied, SourceError,
                           SourceTimeout, StaleMetadata, UnsupportedCapability)
from ..core.models import (AssetDescriptor, AssetVersion, Capabilities, Condition, Content, ItemPage, ItemRequest,
                           ItemResult, Limits, LineagePair, ListItemsRequest, NativeQueryRequest, Origin,
                           ProfileRequest, ReadRequest, ResolvedAsset, ResultPage, RetrieveRequest, SampleRequest,
                           SearchRequest, narrow)
from ..core.metadata import validate_scan
from ..core.plugin import Session
from ..platform.audit import Audit
from ..platform.identity import Caller
from ..platform.secrets import SecretStore
from .registry import PluginRegistry


@dataclass
class _Connection:
    session: Session
    hidden: list[str]  # secret values, to keep out of error messages
    origin: Origin
    users: int = 0
    retired: bool = False


class ConnectionManager:
    """Keeps one session per source, keeps secrets out of error messages, and
    refuses data requests through a connection that was never scanned."""

    def __init__(self, registry: PluginRegistry, store: SecretStore, key: bytes):
        self._registry = registry
        self._store = store
        self._key = key
        self._open: dict[str, _Connection] = {}
        self._lock = threading.Lock()

    def _secrets(self, source: SourceRef) -> dict[str, str]:
        return {k: self._store.resolve(ref) for k, ref in source.secret_refs.items()}

    def _origin(self, source: SourceRef, values: dict[str, str]) -> Origin:
        """Keyed hashes, because the parts include passwords."""
        def digest(*parts: Any) -> str:
            text = json.dumps([source.plugin, *parts], sort_keys=True)
            return hmac.new(self._key, text.encode(), "sha256").hexdigest()
        plugin = self._registry.get(source.plugin)
        try:
            target = plugin.target(source.config, values)
        except DatyviaError:
            raise
        except Exception as e:  # the message could hold a secret
            raise SourceError(f"the {source.plugin} plug-in failed: {type(e).__name__}") from None
        return Origin(digest("connection", source.config, values), digest("target", target))

    def identify(self, source: SourceRef) -> Origin:
        """What a connection made now would use. Does not contact the source."""
        return self._origin(source, self._secrets(source))

    def is_ready(self, source: SourceRef) -> bool:
        """Whether the last scan used the settings and secrets that apply now."""
        try:
            return self.identify(source).connection == source.connection
        except DatyviaError:  # such as a secret that is not set
            return False

    def _acquire(self, source: SourceRef, scanned_only: bool) -> _Connection:
        # Read every time, so a changed or removed secret ends the use of an open session.
        values = self._secrets(source)
        origin = self._origin(source, values)
        if scanned_only and origin.connection != source.connection:
            raise StaleMetadata(f"the settings or secrets of '{source.name}' changed. Its data cannot be used"
                                " until a scan with them succeeds.", details={"reason": "source_changed"})
        with self._lock:
            known = self._open.get(source.id)
            if known is None or known.origin != origin:
                session = self._registry.get(source.plugin).connect(source.config, values)
                self._open[source.id] = _Connection(session, list(values.values()), origin)
                if known:
                    self._retire(known)
                known = self._open[source.id]
            known.users += 1
            return known

    def _release(self, connection: _Connection) -> None:
        with self._lock:
            connection.users -= 1
            if connection.retired:
                self._retire(connection)

    @staticmethod
    def _retire(connection: _Connection) -> None:
        """Close it once the last request that uses it has ended."""
        connection.retired = True
        if not connection.users:
            connection.session.close()

    def run(self, source: SourceRef, work: Callable[[Session], Any], scanned_only: bool = True) -> Any:
        return self.run_with_origin(source, work, scanned_only)[0]

    def run_with_origin(self, source: SourceRef, work: Callable[[Session], Any],
                        scanned_only: bool = False) -> tuple[Any, Origin]:
        used = self._acquire(source, scanned_only)
        result = None
        try:
            result = work(used.session)
            return result, used.origin
        except DatyviaError as e:
            for value in used.hidden:
                e.message = e.message.replace(value, "[secret]")
            raise
        except Exception as e:
            # An unexpected message could hold anything, so only its type is shown.
            raise SourceError(f"the {source.plugin} plug-in failed: {type(e).__name__}") from e
        finally:
            if isinstance(result, Download):
                result.release = lambda: self._release(used)  # it needs the session until its last byte
            else:
                self._release(used)

    def forget(self, source_id: str) -> None:
        with self._lock:
            if known := self._open.pop(source_id, None):
                self._retire(known)

    def close(self) -> None:
        for source_id in list(self._open):
            self.forget(source_id)


class Connector:
    def __init__(self, catalog: Catalog, registry: PluginRegistry, store: SecretStore, audit: Audit,
                 signing_key: bytes, limits: Limits | None = None, record_query_text: bool = True):
        self._catalog = catalog
        self.registry = registry
        self.connections = ConnectionManager(registry, store, signing_key)
        self._audit = audit
        self._key = signing_key
        self._limits = limits or Limits()
        self._record_query_text = record_query_text

    # --- used by the Catalog ---

    def discover(self, source: SourceRef) -> tuple[list[AssetDescriptor], list[LineagePair], Origin]:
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
        (found, lineage), origin = self.connections.run_with_origin(source, work)
        return found, lineage, origin

    # --- sources ---

    def validate_registration(self, plugin: str, config: dict[str, Any], secret_refs: dict[str, str]) -> None:
        manifest = self.registry.get(plugin).manifest
        if set(secret_refs) != set(manifest.secrets):
            raise InvalidRequest(f"{plugin} needs exactly these secrets: {', '.join(manifest.secrets)}")
        self.validate_config(plugin, config)
        for ref in secret_refs.values():
            SecretStore.validate(ref)

    def validate_config(self, plugin: str, config: dict[str, Any]) -> None:
        found = self.registry.get(plugin)
        if extra := set(config) - set(found.manifest.config):
            raise InvalidRequest(f"{plugin} does not accept these settings: {', '.join(sorted(extra))}")
        found.validate_config(config)

    def check(self, source: SourceRef) -> dict[str, Any]:
        return self.connections.run(source, lambda s: s.check(), scanned_only=False)

    # --- capabilities ---

    def _capabilities(self, source: SourceRef, asset: ResolvedAsset) -> Capabilities:
        if asset.status != "active":
            return {}
        plugin = self.registry.get(source.plugin)
        caps = narrow(plugin.manifest.capabilities, plugin.capabilities(asset))
        if "download" in caps:
            caps["download"].max_bytes = self._limits.max_download_bytes
        return caps

    def capabilities(self, caller: Caller, asset_id: str) -> Capabilities:
        source, asset = self._catalog.resolve_and_authorize(caller, "BROWSE", asset_id)
        return self._capabilities(source, asset)

    def can_profile(self, source: SourceRef, asset: ResolvedAsset) -> bool:
        return "profile" in self._capabilities(source, asset)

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

    # --- items of an object store ---

    def list_items(self, caller: Caller, asset_id: str, req: ListItemsRequest) -> ItemPage:
        def work(session: Session, asset: ResolvedAsset) -> ItemPage:
            # A cursor must not continue once other assets govern other prefixes.
            binding = _digest([caller.id, asset_id, asset.generation, asset.schema_version, asset.reserved,
                               req.model_dump(exclude={"cursor"})])
            inner = req.model_copy(update={"cursor": self._open(req.cursor, binding)})
            page = session.list_items(asset, inner, self._limits)
            if not all(asset.owns(i.key) for i in page.items):
                raise SourceError("the plug-in listed items that belong to another asset")
            if page.next_cursor:
                page.next_cursor = self._seal(page.next_cursor, binding)
            return page
        return self._run(caller, "list", asset_id, req, work, self._describe_key(req.prefix))

    def stat_item(self, caller: Caller, asset_id: str, req: ItemRequest) -> ItemResult:
        work = lambda s, a: ItemResult(item=_find_item(lambda: s.stat_item(a, req, self._limits)))
        return self._run(caller, "stat", asset_id, req, work, self._describe_key(req.key))

    def download(self, caller: Caller, asset_id: str, req: ItemRequest) -> Download:
        """Open an item. The caller must close the result, which completes the audit record."""
        def work(session: Session, asset: ResolvedAsset) -> Download:
            most = self._limits.max_download_bytes
            content = _find_item(lambda: session.open_item(asset, req, self._limits))
            if content.item.size is not None and content.item.size > most:
                content.close()
                raise LimitExceeded(f"the item has {content.item.size} bytes; at most {most} can be downloaded",
                                    details={"reason": "too_large", "size": content.item.size, "max_bytes": most})
            return Download(content, most, self._limits.download_seconds)
        return self._run(caller, "download", asset_id, req, work, self._describe_key(req.key))

    def _describe_key(self, key: str) -> dict[str, Any]:
        """A key can name a person, so its text is recorded only where query text is."""
        if not key:
            return {}
        return {"key_sha256": hashlib.sha256(key.encode("utf-8", "surrogatepass")).hexdigest(),
                **({"key": key} if self._record_query_text else {})}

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
             work: Callable[[Session, ResolvedAsset], Any], extra: dict[str, Any] | None = None) -> Any:
        detail = {**_describe(req), **(extra or {})}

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

            def versioned(session: Session) -> Any:
                page = work(session, asset)
                page.asset_version = AssetVersion(**version)
                return page
            return source, "/".join([source.name, *asset.path]), versioned
        return self._audited(caller, operation, asset_id, detail, prepare)

    def _audited(self, caller: Caller, operation: str, target_id: str, detail: dict[str, Any],
                 prepare: Callable[[], tuple[SourceRef, str, Callable[[Session], Any]]]) -> Any:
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

        def finish(**outcome: Any) -> None:
            self._audit.write("outcome", request_id, caller, operation, target_id, name, **outcome,
                              duration_ms=round((time.monotonic() - started) * 1000))
        try:
            result = self.connections.run(source, work)
        except BaseException as e:
            finish(status="error", error=getattr(e, "code", "SOURCE_ERROR"))
            raise
        if isinstance(result, Download):
            result.finish = finish  # not over until the last byte
        elif isinstance(result, ItemPage):
            finish(status="ok", items=len(result.items))
        elif isinstance(result, ItemResult):
            finish(status="ok", items=1)
        else:
            finish(status="ok", rows=len(result.rows))
        return result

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


class Download:
    """An item on its way to the caller: counted, limited, and audited when it ends."""

    def __init__(self, content: Content, max_bytes: int, seconds: float):
        self.item = content.item
        self.asset_version: AssetVersion | None = None
        self.finish: Callable[..., None] = lambda **_: None
        self.release: Callable[[], None] = lambda: None
        self.seconds = seconds
        self._content, self._max = content, max_bytes
        self._deadline = time.monotonic() + seconds
        self._sent = 0
        self._outcome: dict[str, Any] | None = None
        self._closed = False

    def __iter__(self) -> Iterator[bytes]:
        try:
            for chunk in self._content.chunks:
                # The stated size may be missing or wrong, so the real bytes count.
                if self._sent + len(chunk) > self._max:
                    raise LimitExceeded(f"the item is larger than {self._max} bytes")
                if time.monotonic() > self._deadline:
                    raise SourceTimeout(f"the download took longer than {self.seconds:g} seconds")
                self._sent += len(chunk)
                yield chunk
            if self.item.size not in (None, self._sent):
                raise SourceError("the source ended the item early")
            self._outcome = {"status": "ok"}
        except DatyviaError as e:
            self._outcome = {"status": "error", "error": e.code}
            raise
        except Exception as e:
            self._outcome = {"status": "error", "error": "SOURCE_ERROR"}
            raise SourceError(f"reading the item failed: {type(e).__name__}") from None

    def close(self, otherwise: str = "cancelled") -> None:
        """Release the source. `otherwise` is recorded if the item did not end by itself.
        `bytes` counts what was handed over, not what the caller received."""
        if self._closed:
            return
        self._closed = True
        try:
            try:
                self._content.close()
            finally:
                self.release()
        finally:
            self.finish(**(self._outcome or {"status": otherwise}), bytes=self._sent)


def _find_item(find: Callable[[], Any]) -> Any:
    try:
        return find()
    except NotFound:
        raise _no_item() from None


def _no_item() -> NotFound:
    """The same answer whether the item does not exist or belongs to another
    asset, so nobody can use it to probe for hidden items."""
    return NotFound("this asset has no such item")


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


def _validate(operation: str, req: Any, asset: ResolvedAsset, caps: Capabilities) -> None:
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

    if isinstance(req, ItemRequest) and not asset.owns(req.key):
        raise _no_item()
    if isinstance(req, ListItemsRequest) and req.prefix and not req.prefix.startswith(asset.facets["storage"]["prefix"]):
        raise InvalidRequest(f"the prefix must start with '{asset.facets['storage']['prefix']}'")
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
