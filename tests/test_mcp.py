"""The MCP adapter, used through the official client and a real server, in both generations of the protocol."""

import json
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import anyio
import httpx
import httpx2
import pytest
import uvicorn
from conftest import SECRET, World
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from memory_plugin import MemoryPlugin, table
from memory_store import StorePlugin, scope

from datyvia.api import mcp as adapter
from datyvia.api.app import create_app

ROWS = [[str(i), f"name {i}"] for i in range(5)]
FILES = {"a.txt": "héllo".encode(), "hr/list.txt": b"hr data", "bin": b"\xff\xfe\x00", "zero": b"a\x00b", "cut": b"ok\xc3"}


class Agent:
    def __init__(self, url, token, mode="auto", **headers):
        self.url, self.mode = url, mode
        self.headers = {"Authorization": f"Bearer {token}", **headers}

    def use(self, work):
        async def main():
            async with httpx2.AsyncClient(headers=self.headers, timeout=10) as http:
                async with Client(streamable_http_client(self.url, http_client=http), mode=self.mode) as client:
                    return await work(client)
        return anyio.run(main)

    def call(self, name, error=None, **arguments):
        result = self.use(lambda c: c.call_tool(name, arguments))
        body = json.loads(result.content[0].text)
        assert result.is_error == bool(error), body
        if error:
            assert body["error"]["code"] == error, body
            return body["error"]
        return body


@pytest.fixture
def served(tmp_path):
    memory, store = MemoryPlugin(), StorePlugin(dict(FILES))
    w = World(tmp_path, {"memory": memory, "store": store})
    w.plugin, w.store = memory, store
    w.sid = w.source(table("s", "customer", rows=ROWS), table("s", "salary", rows=[["1", "secret pay"]]))
    store.assets = [scope("b"), scope("b", "hr/")]
    files = w.call("POST", "/sources", status=201, json={"name": "files", "plugin": "store", "secrets": {}})["source_id"]
    w.call("POST", f"/sources/{files}/scan")
    w.customer, w.salary, w.bucket = w.id("s", "customer"), w.id("s", "salary"), w.id("b", source="files")
    w.pid, w.token = w.principal("agent")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(create_app(w.rt, scheduler=False), port=port, log_level="critical"))
    thread = threading.Thread(target=server.run)
    thread.start()
    while not server.started:
        time.sleep(0.01)
    w.url = f"http://127.0.0.1:{port}/mcp"
    yield w
    server.should_exit = True
    thread.join(10)
    assert not thread.is_alive()


@pytest.fixture(params=["auto", "legacy"])
def agent(served, request):
    return Agent(served.url, served.token, request.param)


def test_an_agent_finds_describes_and_reads(served, agent):
    served.grant(served.pid, "READ", served.customer)
    found = agent.call("search_assets", query="customer")
    assert [a["asset_id"] for a in found["assets"]] == [served.customer]
    about = agent.call("describe_asset", asset_id=served.customer)
    assert about["can_read"] and about["operations"]["read"] == {"filter_operators": ["eq"], "pagination": True}
    assert "native_query" not in about["operations"]

    page = agent.call("read_rows", asset_id=served.customer, limit=3)
    assert page["rows"] == ROWS[:3] and page["asset_version"] == {"generation": 1, "schema_version": 1}
    rest = agent.call("read_rows", asset_id=served.customer, limit=3, cursor=page["next_cursor"])
    assert rest["rows"] == ROWS[3:] and rest["next_cursor"] is None
    condition = {"field": "id", "op": "eq", "value": "2"}
    assert agent.call("read_rows", asset_id=served.customer, filter=condition, fields=["name"])["rows"] == [["name 2"]]
    assert len(agent.call("sample_rows", asset_id=served.customer, limit=2)["rows"]) == 2


def test_tools_only_read_and_describe_themselves(served, agent):
    tools = agent.use(lambda c: c.list_tools()).tools
    assert [t.name for t in tools] == ["search_assets", "browse", "describe_asset", "get_lineage", "read_rows",
                                       "search_rows", "get_row", "sample_rows", "profile_asset", "list_files", "read_file"]
    for t in tools:
        assert t.annotations.read_only_hint and t.description
        assert t.input_schema["type"] == "object" and t.input_schema["additionalProperties"] is False


def test_permissions_are_the_same_as_in_rest(served):
    agent = Agent(served.url, served.token)
    assert agent.call("search_assets")["total"] == 0
    assert agent.call("browse") == {"total": 0, "sources": []}
    for tool in ("describe_asset", "read_rows", "get_lineage"):
        agent.call(tool, error="NOT_FOUND", asset_id=served.salary)
    served.grant(served.pid, "BROWSE", served.sid)
    assert [s["name"] for s in agent.call("browse")["sources"]] == ["mem"]
    schema = agent.call("browse", parent_id=served.sid)["assets"][0]
    inside = agent.call("browse", parent_id=schema["asset_id"], limit=1, offset=1)
    assert inside["total"] == 2 and [a["path"] for a in inside["assets"]] == [["s", "salary"]]
    assert agent.call("describe_asset", asset_id=served.salary)["can_read"] is False
    agent.call("read_rows", error="PERMISSION_DENIED", asset_id=served.salary)
    # An administrator needs a grant to read data here too.
    Agent(served.url, served.admin).call("read_rows", error="PERMISSION_DENIED", asset_id=served.salary)
    assert served.plugin.calls == 0


def test_every_request_proves_who_it_is_from(served):
    ask = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
    headers = {"Accept": "application/json, text/event-stream", "MCP-Protocol-Version": "2025-06-18"}
    good = {**headers, "Authorization": f"Bearer {served.token}"}

    def status(h, method="POST"):
        return httpx.request(method, served.url, json=ask, headers=h).status_code
    assert status(good) == 200
    refused = httpx.post(served.url, json=ask, headers={**headers, "Authorization": "Bearer dty_wrong"})
    assert refused.status_code == 401 and refused.headers["WWW-Authenticate"] == "Bearer"
    assert status(headers) == 401 and status({**headers, "Authorization": f"Basic {served.token}"}) == 401
    assert status(headers, "GET") == 401 and status(good, "GET") == 405
    # A web page elsewhere, or a foreign name pointed at this computer.
    assert status({**good, "Origin": "https://evil.example"}) == 403
    assert status({**good, "Host": "evil.example"}) == 421
    served.rt.identity.rotate("agent")
    assert status(good) == 401


def test_callers_at_the_same_time_are_not_mixed_up(served, agent):
    other_id, other = served.principal("other")
    served.grant(served.pid, "READ", served.customer)
    served.grant(other_id, "READ", served.salary)
    agents = [Agent(served.url, t, agent.mode) for t in (served.token, other)] * 8
    with ThreadPoolExecutor(16) as pool:
        seen = list(pool.map(lambda a: [x["asset_id"] for x in a.call("search_assets")["assets"]], agents))
    assert seen == [[served.customer], [served.salary]] * 8


def test_bad_arguments_never_reach_the_source(served, agent):
    served.grant(served.pid, "READ", served.customer)
    # Ignoring a misspelled filter would return every row as if it matched.
    error = agent.call("read_rows", error="INVALID_REQUEST", asset_id=served.customer, filters=[])
    assert "filters" in error["message"]
    agent.call("read_rows", error="INVALID_REQUEST", asset_id=served.customer, limit=5000)
    agent.call("read_rows", error="INVALID_REQUEST")
    agent.call("read_rows", error="UNSUPPORTED_CAPABILITY", asset_id=served.customer, sort=[{"field": "id"}])
    agent.call("native_query", error="INVALID_REQUEST", query="SELECT 1")
    stale = agent.call("read_rows", error="STALE_METADATA", asset_id=served.customer, expected_schema_version=9)
    assert stale["details"]["reason"] == "version_changed"
    assert served.plugin.calls == 0


def test_reads_are_audited_with_the_stated_user(served):
    served.grant(served.pid, "READ", served.customer)
    Agent(served.url, served.token, **{"X-Datyvia-On-Behalf-Of": "ana"}).call("read_rows", asset_id=served.customer)
    outcome, start = served.call("GET", "/audit?limit=2")
    assert (start["phase"], outcome["phase"], outcome["detail"]["rows"]) == ("start", "outcome", 5)
    assert start["principal"] == "agent" and start["on_behalf_of"] == "ana"


def test_a_result_that_is_too_large_is_refused_whole(served, monkeypatch):
    monkeypatch.setattr(adapter, "MAX_RESULT", 200)
    served.grant(served.pid, "READ", served.customer)
    agent = Agent(served.url, served.token)
    assert agent.call("read_rows", error="LIMIT_EXCEEDED", asset_id=served.customer)["details"]["reason"] == "too_large"
    one = {"field": "id", "op": "eq", "value": "0"}
    assert agent.call("read_rows", asset_id=served.customer, filter=one)["rows"] == ROWS[:1]


def test_an_unexpected_failure_says_nothing_about_the_inside(served, monkeypatch):
    def fail(*_):
        raise RuntimeError(f"at /srv with {SECRET}")
    monkeypatch.setattr(served.rt.catalog.lineage, "graph", fail)
    error = Agent(served.url, served.token).call("get_lineage", error="INTERNAL", asset_id=served.customer)
    assert error["message"] == "the tool failed unexpectedly"


def test_text_files_are_read_up_to_a_limit(served):
    served.grant(served.pid, "READ", served.bucket)
    agent = Agent(served.url, served.token)
    read = lambda key, **more: agent.call("read_file", asset_id=served.bucket, key=key, **more)
    outcome = lambda: served.call("GET", "/audit?limit=1")[0]["detail"]

    assert "hr/list.txt" not in [i["key"] for i in agent.call("list_files", asset_id=served.bucket)["items"]]
    whole = read("a.txt")
    assert (whole["text"], whole["truncated"]) == ("héllo", False)
    assert outcome()["status"] == "ok" and outcome()["bytes"] == 6
    assert read("a.txt", max_bytes=6)["truncated"] is False
    part = read("a.txt", max_bytes=2)  # ends inside the é
    assert (part["text"], part["truncated"]) == ("h", True)
    assert outcome()["status"] == "partial"
    for key in ("bin", "zero", "cut"):
        read(key, error="UNSUPPORTED_CAPABILITY")
    assert served.store.closed == 6
    for key in ("hr/list.txt", "/hr/list.txt", "nope"):  # protected, disguised, and not there
        assert read(key, error="NOT_FOUND")["message"] == "this asset has no such item"
