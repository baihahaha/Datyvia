"""REST adapter. It translates HTTP and holds no logic of its own."""

# No postponed annotations here: FastAPI must see the local `Who` and `Admin` types.
import logging
import re
import secrets
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any, Literal

import anyio
from fastapi import Body, Depends, FastAPI, Header, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from pydantic import Field
from starlette.concurrency import run_in_threadpool
from starlette.requests import ClientDisconnect
from starlette.routing import Route

from ..core.errors import DatyviaError, PermissionDenied
from ..connector.executor import Download
from ..core.models import (ItemPage, ItemRequest, ItemResult, ListItemsRequest, NativeQueryRequest, ProfileRequest, ReadRequest, ResultPage, RetrieveRequest,
                           SampleRequest, SearchRequest, Strict)
from ..platform.identity import Caller
from ..platform.runtime import Runtime
from .mcp import McpEndpoint

log = logging.getLogger("datyvia")


class SourceIn(Strict):
    name: str = Field(min_length=1, max_length=100)
    plugin: str
    secrets: dict[str, str]
    config: dict[str, Any] = {}
    lineage_namespace: str | None = None
    scan_interval_hours: int | None = Field(24, ge=1)


class ConfigIn(Strict):
    config: dict[str, Any]


class ResolveIn(Strict):
    source: str
    path: list[str]


class CuratedIn(Strict):
    description: str | None = None
    owner: str | None = None
    tags: list[str] = []
    sensitive: bool = False
    sensitive_fields: list[str] = []


class ApproveIn(Strict):
    generation: int
    schema_version: int
    review_id: str | None  # required, so that nobody approves without naming what they saw


class GrantIn(Strict):
    principal_id: str
    privilege: Literal["BROWSE", "READ", "NATIVE_QUERY", "MANAGE"]
    target_id: str


class PrincipalIn(Strict):
    name: str = Field(min_length=1, max_length=100)
    kind: Literal["user", "service", "group"] = "service"
    is_admin: bool = False


class MemberIn(Strict):
    member_id: str


class ItemResponse(StreamingResponse):
    """Streams a download and always releases it, also when the caller leaves."""

    def __init__(self, download: Download):
        item = download.item
        kind = item.content_type or ""
        # The stored type and the key come from strangers, so a browser must neither run nor name anything by them.
        headers = {"Content-Disposition": "attachment", "X-Content-Type-Options": "nosniff", "Cache-Control": "no-store",
                   "Datyvia-Generation": str(download.asset_version.generation),
                   "Datyvia-Schema-Version": str(download.asset_version.schema_version)}
        if item.size is not None:
            headers["Content-Length"] = str(item.size)
        if item.version and re.fullmatch(r"[\x21-\x7e]+", item.version):
            headers["Datyvia-Item-Version"] = item.version
        super().__init__(iter(download), headers=headers, media_type=kind if re.fullmatch(
            r"[\w.+-]+/[\w.+-]+(; ?charset=[\w-]+)?", kind, re.ASCII) else "application/octet-stream")
        self._download = download

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        late = None
        try:
            # Also ends a caller that stops reading, which the stream itself cannot notice.
            with anyio.move_on_after(self._download.seconds) as late:
                await super().__call__(scope, receive, send)
        except (DatyviaError, ClientDisconnect) as e:
            # The status was sent long ago. Ending without the promised bytes tells the caller.
            log.warning("a download ended early: %s", getattr(e, "code", "the caller left"))
        finally:
            with anyio.CancelScope(shield=True):
                await run_in_threadpool(self._download.close, "timeout" if late and late.cancel_called else "cancelled")


def changed_sources(rt: Runtime, tried: dict[str, str]) -> list[str]:
    """Sources that cannot be read until they are scanned, because their settings
    or secrets changed. Each change is tried once here, then on the normal schedule."""
    found = []
    for source in rt.catalog.scheduled_sources():
        try:
            current = rt.connector.connections.identify(source).connection
        except DatyviaError:
            continue  # a secret cannot be read; a scan would only fail too
        if current != source.connection and tried.get(source.id) != current:
            tried[source.id] = current
            found.append(source.id)
    return found


def run_due_scans(rt: Runtime, tried: dict[str, str]) -> None:
    for source_id in dict.fromkeys([*rt.catalog.due_sources(), *changed_sources(rt, tried)]):
        try:
            rt.catalog.scan(source_id, rt.connector)
        except Exception as e:  # one bad source must not stop the others
            log.warning("scheduled scan of %s failed: %s", source_id, type(e).__name__)


def create_app(runtime: Runtime | None = None, scheduler: bool = True) -> FastAPI:
    rt = runtime or Runtime.default()
    catalog, connector, gov = rt.catalog, rt.connector, rt.catalog.governance
    mcp = McpEndpoint(rt)
    stop = threading.Event()

    def schedule() -> None:
        tried: dict[str, str] = {}
        while not stop.wait(60):
            try:
                run_due_scans(rt, tried)
            except Exception as e:  # nothing would start this thread again
                log.warning("the scheduled scans failed: %s", type(e).__name__)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        if scheduler:
            threading.Thread(target=schedule, daemon=True).start()
        async with mcp.lifespan():
            yield
        stop.set()
        rt.close()

    app = FastAPI(title="Datyvia", version="0.1.0", lifespan=lifespan)
    app.router.routes.append(Route("/mcp", mcp))  # for agents; it checks tokens itself

    def caller(authorization: Annotated[str | None, Header()] = None,
               x_datyvia_on_behalf_of: Annotated[str | None, Header()] = None) -> Caller:
        scheme, _, token = (authorization or "").partition(" ")
        return rt.identity.authenticate(token if scheme.lower() == "bearer" else None, x_datyvia_on_behalf_of)

    Who = Annotated[Caller, Depends(caller)]

    def admin(who: Who) -> Caller:
        if not who.is_admin:
            raise PermissionDenied("only an administrator can do this")
        return who

    Admin = Annotated[Caller, Depends(admin)]

    def record(who: Caller, operation: str, target: str, **detail: Any) -> None:
        rt.audit.write("change", "req_" + secrets.token_hex(8), who, operation, target, **detail)

    @app.exception_handler(DatyviaError)
    def on_error(_: Request, e: DatyviaError) -> JSONResponse:
        headers = {"Retry-After": str(e.retry_after)} if e.retry_after else None
        return JSONResponse({"error": {"code": e.code, "message": e.message, "retry_after": e.retry_after,
                                       "details": e.details}},
                            e.http_status, headers)

    @app.exception_handler(RequestValidationError)
    def on_invalid(_: Request, e: RequestValidationError) -> JSONResponse:
        text = "; ".join(f"{'.'.join(str(p) for p in x['loc'][1:])}: {x['msg']}" for x in e.errors())
        return JSONResponse({"error": {"code": "INVALID_REQUEST", "message": text, "retry_after": None,
                                       "details": None}}, 400)

    @app.get("/", include_in_schema=False)
    def ui() -> FileResponse:
        return FileResponse(Path(__file__).parent / "static" / "index.html", headers={
            "Content-Security-Policy": "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline';"
                                       " connect-src 'self'; frame-ancestors 'none'; base-uri 'none'"})

    @app.get("/v1/me")
    def me(who: Who) -> dict[str, Any]:
        return {"id": who.id, "name": who.name, "is_admin": who.is_admin}

    # --- sources ---

    @app.get("/v1/plugins")
    def plugins(who: Who) -> list[dict[str, Any]]:
        return [p.manifest.model_dump() for p in connector.registry.all()]

    @app.get("/v1/sources")
    def sources(who: Who) -> list[dict[str, Any]]:
        return catalog.list_sources(who)

    @app.post("/v1/sources", status_code=201)
    def register(body: SourceIn, who: Admin) -> dict[str, str]:
        connector.validate_registration(body.plugin, body.config, body.secrets)
        source_id = catalog.register_source(who, body.name, body.plugin, body.config, body.secrets,
                                            body.lineage_namespace, body.scan_interval_hours)
        record(who, "register_source", source_id, name=body.name)
        return {"source_id": source_id}

    @app.patch("/v1/sources/{source_id}", status_code=204)
    def configure(source_id: str, body: ConfigIn, who: Who) -> None:
        connector.validate_config(catalog.authorize_source(who, "MANAGE", source_id).plugin, body.config)
        catalog.configure_source(who, source_id, body.config)
        record(who, "configure_source", source_id)

    @app.delete("/v1/sources/{source_id}", status_code=204)
    def remove(source_id: str, who: Who) -> None:
        catalog.remove_source(who, source_id)
        connector.connections.forget(source_id)
        record(who, "remove_source", source_id)

    @app.post("/v1/sources/{source_id}/check")
    def check(source_id: str, who: Who) -> dict[str, Any]:
        return connector.check(catalog.authorize_source(who, "MANAGE", source_id))

    @app.post("/v1/sources/{source_id}/scan")
    def scan(source_id: str, who: Who) -> dict[str, int]:
        catalog.authorize_source(who, "MANAGE", source_id)
        return catalog.scan(source_id, connector)

    @app.get("/v1/sources/{source_id}/children")
    def source_children(source_id: str, who: Who) -> list[dict[str, Any]]:
        return catalog.children(who, source_id)

    # --- discovery ---

    @app.get("/v1/assets")
    def search_assets(who: Who, q: str = "", kind: str | None = None, tag: str | None = None,
                      source_id: str | None = None, include_missing: bool = False,
                      limit: Annotated[int, Query(ge=1, le=500)] = 50,
                      offset: Annotated[int, Query(ge=0)] = 0) -> dict[str, Any]:
        return catalog.search(who, q, kind, tag, source_id, include_missing, limit, offset)

    @app.post("/v1/resolve")
    def resolve(body: ResolveIn, who: Who) -> dict[str, Any]:
        return catalog.resolve(who, body.source, body.path)

    @app.get("/v1/assets/{asset_id}")
    def asset(asset_id: str, who: Who) -> dict[str, Any]:
        return catalog.get_asset(who, asset_id)

    @app.get("/v1/assets/{asset_id}/children")
    def children(asset_id: str, who: Who) -> list[dict[str, Any]]:
        return catalog.children(who, asset_id)

    @app.get("/v1/assets/{asset_id}/history")
    def history(asset_id: str, who: Who) -> list[dict[str, Any]]:
        return catalog.history(who, asset_id)

    @app.get("/v1/assets/{asset_id}/capabilities")
    def capabilities(asset_id: str, who: Who) -> dict[str, Any]:
        caps = connector.capabilities(who, asset_id)
        return {"asset_id": asset_id, "operations": {k: v.model_dump() for k, v in caps.items()}}

    @app.get("/v1/changes")
    def changes(who: Who, after: Annotated[int, Query(ge=0)] = 0,
                limit: Annotated[int, Query(ge=1, le=1000)] = 100) -> dict[str, Any]:
        return catalog.changes(who, after, limit)

    # --- data ---

    @app.post("/v1/assets/{asset_id}/read")
    def read(asset_id: str, body: ReadRequest, who: Who) -> ResultPage:
        return connector.read(who, asset_id, body)

    @app.post("/v1/assets/{asset_id}/search")
    def search(asset_id: str, body: SearchRequest, who: Who) -> ResultPage:
        return connector.search(who, asset_id, body)

    @app.post("/v1/assets/{asset_id}/retrieve")
    def retrieve(asset_id: str, body: RetrieveRequest, who: Who) -> ResultPage:
        return connector.retrieve(who, asset_id, body)

    @app.post("/v1/assets/{asset_id}/sample")
    def sample(asset_id: str, body: SampleRequest, who: Who) -> ResultPage:
        return connector.sample(who, asset_id, body)

    @app.post("/v1/assets/{asset_id}/profile")
    def profile(asset_id: str, body: ProfileRequest, who: Who) -> ResultPage:
        return connector.profile(who, asset_id, body)

    @app.post("/v1/sources/{source_id}/native-query")
    def native_query(source_id: str, body: NativeQueryRequest, who: Who) -> ResultPage:
        return connector.native_query(who, source_id, body)

    @app.post("/v1/assets/{asset_id}/items/list")
    def list_items(asset_id: str, body: ListItemsRequest, who: Who) -> ItemPage:
        return connector.list_items(who, asset_id, body)

    @app.post("/v1/assets/{asset_id}/items/stat")
    def stat_item(asset_id: str, body: ItemRequest, who: Who) -> ItemResult:
        return connector.stat_item(who, asset_id, body)

    @app.post("/v1/assets/{asset_id}/items/download", response_class=StreamingResponse)
    def download(asset_id: str, body: ItemRequest, who: Who) -> ItemResponse:
        return ItemResponse(connector.download(who, asset_id, body))

    # --- governance ---

    @app.patch("/v1/assets/{asset_id}/metadata")
    def curate(asset_id: str, body: CuratedIn, who: Who) -> dict[str, Any]:
        given = body.model_dump(exclude_unset=True)
        result = gov.update_curated(who, asset_id, given)
        record(who, "update_metadata", asset_id, fields=sorted(given))
        return result

    @app.post("/v1/assets/{asset_id}/approve", status_code=204)
    def approve(asset_id: str, body: ApproveIn, who: Who) -> None:
        gov.approve(who, asset_id, body.generation, body.schema_version, body.review_id)
        record(who, "approve", asset_id, generation=body.generation, schema_version=body.schema_version,
               review_id=body.review_id)

    @app.get("/v1/grants")
    def grants(target_id: str, who: Who) -> list[dict[str, Any]]:
        return gov.grants_on(who, target_id)

    @app.post("/v1/grants", status_code=201)
    def grant(body: GrantIn, who: Who) -> dict[str, str]:
        grant_id = gov.grant(who, body.principal_id, body.privilege, body.target_id)
        record(who, "grant", body.target_id, privilege=body.privilege, principal_id=body.principal_id)
        return {"grant_id": grant_id}

    @app.delete("/v1/grants/{grant_id}", status_code=204)
    def revoke(grant_id: str, who: Who) -> None:
        target = gov.revoke(who, grant_id)
        record(who, "revoke", target, grant_id=grant_id)

    @app.get("/v1/principals")
    def principals(who: Admin) -> list[dict[str, Any]]:
        return rt.identity.list()

    @app.post("/v1/principals", status_code=201)
    def create_principal(body: PrincipalIn, who: Admin) -> dict[str, Any]:
        principal_id, token = rt.identity.create(body.name, body.kind, body.is_admin)
        record(who, "create_principal", principal_id, name=body.name, is_admin=body.is_admin)
        return {"principal_id": principal_id, "token": token}

    @app.post("/v1/principals/{group_id}/members", status_code=204)
    def add_member(group_id: str, body: MemberIn, who: Admin) -> None:
        rt.identity.add_member(group_id, body.member_id)
        record(who, "add_member", group_id, member_id=body.member_id)

    @app.get("/v1/audit")
    def audit(who: Admin, limit: Annotated[int, Query(ge=1, le=1000)] = 100,
              before: int | None = None) -> list[dict[str, Any]]:
        return rt.audit.list(limit, before)

    # --- lineage ---

    @app.get("/v1/assets/{asset_id}/lineage")
    def lineage(asset_id: str, who: Who, direction: Literal["upstream", "downstream"] = "upstream",
                depth: Annotated[int, Query(ge=1, le=10)] = 3) -> dict[str, Any]:
        return catalog.lineage.graph(who, asset_id, direction, depth)

    @app.post("/v1/lineage")
    def report_lineage(event: Annotated[dict[str, Any], Body()], who: Who) -> dict[str, Any]:
        result = catalog.lineage.report(who, event)
        record(who, "report_lineage", "lineage", recorded=result["recorded"])
        return result

    return app
