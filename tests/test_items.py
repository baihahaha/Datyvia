"""Items of an object store: who governs them, and how content is streamed."""

import base64
import hashlib
import json
import socket
import threading
import time

import httpx
import pytest
import uvicorn
from conftest import World
from memory_store import StorePlugin, scope

from datyvia.api.app import create_app
from datyvia.core.models import AssetDescriptor, Limits, plain_key
from datyvia.core.metadata import validate_scan

ITEMS = {"a.txt": b"public", "hr/list.txt": b"hr data", "hr/pay/x.txt": b"salaries", "hr2/y.txt": b"other", "z.txt": b""}
ALL = [scope("b"), scope("b", "hr/"), scope("b", "hr/", "hr/pay/")]


class Store:
    def __init__(self, home):
        self.plugin = StorePlugin(dict(ITEMS))
        self.w = World(home, {"store": self.plugin})
        self.plugin.assets = ALL
        self.sid = self.w.call("POST", "/sources", status=201, json={
            "name": "files", "plugin": "store", "secrets": {}})["source_id"]
        self.scan()
        self.bucket, self.hr, self.pay = (self.w.id(*a.path, source="files") for a in ALL)
        self.pid, self.token = self.w.principal("agent")

    def scan(self, *assets):
        self.plugin.assets = list(assets) or self.plugin.assets
        return self.w.call("POST", f"/sources/{self.sid}/scan")

    def mark(self, asset, sensitive=True):
        self.w.call("PATCH", f"/assets/{asset}/metadata", json={"sensitive": sensitive})

    def keys(self, asset, **body):
        return [i["key"] for i in self.w.call("POST", f"/assets/{asset}/items/list", self.token, json=body)["items"]]

    def get(self, asset, key, **body):
        return self.w.http.post(f"/v1/assets/{asset}/items/download", json={"key": key, **body},
                                headers={"Authorization": f"Bearer {self.token}"})

    def audit(self, n=2):
        return self.w.call("GET", f"/audit?limit={n}")


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path)
    yield s
    s.w.rt.close()


# --- who governs an item ---


def test_each_item_belongs_to_one_asset(store):
    store.w.grant(store.pid, "READ", store.sid)
    assert store.keys(store.bucket) == ["a.txt", "hr2/y.txt", "z.txt"]
    assert store.keys(store.hr) == ["hr/list.txt"]
    assert store.keys(store.pay) == ["hr/pay/x.txt"]
    assert store.get(store.hr, "hr/list.txt").content == b"hr data"
    calls = store.plugin.calls
    for asset, key in ((store.bucket, "hr/list.txt"), (store.hr, "hr/pay/x.txt"), (store.hr, "a.txt"),
                       (store.pay, "hr/list.txt"), (store.hr, "hr2/y.txt")):
        assert store.get(asset, key).status_code == 404
    assert store.plugin.calls == calls  # never asked


@pytest.mark.parametrize("key", ["hr/list.txt", "/hr/list.txt", "//hr//list.txt", "hr//list.txt", "hr\\list.txt",
                                 "./hr/list.txt", "q/../hr/list.txt", "q\\..\\hr/list.txt", "../hr/list.txt"])
def test_disguised_key_does_not_reach_a_protected_prefix(store, key):
    """The store would open the file for every one of these."""
    assert store.plugin.items[plain_key(key)] == b"hr data"
    store.w.grant(store.pid, "READ", store.bucket)
    store.mark(store.hr)
    calls = store.plugin.calls
    hidden, absent = store.get(store.bucket, key), store.get(store.bucket, "nothing")
    assert hidden.status_code == 404 and hidden.json() == absent.json()  # cannot be told apart
    stat = store.w.call("POST", f"/assets/{store.bucket}/items/stat", store.token, status=404, json={"key": key})
    assert stat == absent.json() and store.plugin.calls == calls + 1


def test_unusual_keys_still_work_where_they_belong(store):
    store.w.grant(store.pid, "READ", store.bucket)
    assert store.get(store.bucket, "/a.txt").content == b"public"
    assert store.get(store.hr, "hr/../a.txt").status_code == 404  # leaves its own prefix


def test_sensitive_prefix_needs_its_own_grant(store):
    store.w.grant(store.pid, "READ", store.bucket)
    assert store.keys(store.pay) == ["hr/pay/x.txt"]
    store.mark(store.hr)
    for asset in (store.hr, store.pay):
        store.w.call("POST", f"/assets/{asset}/items/list", store.token, status=403, json={})
        assert store.get(asset, "hr/pay/x.txt").status_code == 403
    assert store.keys(store.bucket) == ["a.txt", "hr2/y.txt", "z.txt"]
    store.w.grant(store.pid, "READ", store.pay)
    assert store.get(store.pay, "hr/pay/x.txt").content == b"salaries"
    assert store.get(store.hr, "hr/list.txt").status_code == 403


def test_browse_shows_no_keys(store):
    store.w.grant(store.pid, "BROWSE", store.sid)
    store.w.call("POST", f"/assets/{store.bucket}/items/list", store.token, status=403, json={})
    store.w.call("POST", f"/assets/{store.bucket}/items/stat", store.token, status=403, json={"key": "a.txt"})
    assert store.w.call("GET", f"/assets/{store.bucket}/capabilities", store.token)["operations"].keys() == {
        "list", "stat", "download"}


def test_dropping_a_prefix_never_opens_it_silently(store):
    store.w.grant(store.pid, "READ", store.bucket)
    store.mark(store.hr)
    store.scan(ALL[0])  # someone removed both prefixes from the settings
    assert store.keys(store.bucket) == ["a.txt", "hr2/y.txt", "z.txt"]
    assert store.get(store.bucket, "hr/list.txt").status_code == store.get(store.bucket, "hr/pay/x.txt").status_code == 404
    store.mark(store.hr, False)  # a person decides
    assert store.keys(store.bucket) == sorted(ITEMS)


def test_ordinary_prefix_returns_to_its_bucket(store):
    store.w.grant(store.pid, "READ", store.bucket)
    store.scan(ALL[0])
    assert store.keys(store.bucket) == sorted(ITEMS)


def test_inner_prefix_keeps_protection_when_the_outer_one_goes(store):
    store.w.grant(store.pid, "READ", store.bucket)
    store.mark(store.hr)
    assert store.scan(ALL[0], scope("b", "hr/pay/"))["sensitivity_kept"] == 1
    assert store.w.id("b", "hr/pay/", source="files") == store.pay
    assert store.get(store.pay, "hr/pay/x.txt").status_code == 403


def test_cursor(store):
    store.w.grant(store.pid, "READ", store.bucket)
    path = f"/assets/{store.bucket}/items/list"
    first = store.w.call("POST", path, store.token, json={"limit": 1})
    assert b"hr/" not in base64.urlsafe_b64decode(first["next_cursor"])
    assert store.keys(store.bucket, limit=1, cursor=first["next_cursor"]) == ["hr2/y.txt"]
    store.scan(*ALL, scope("b", "hr2/"))  # another asset now governs part of it
    store.w.call("POST", path, store.token, status=400, json={"limit": 1, "cursor": first["next_cursor"]})
    store.w.call("POST", path, store.token, status=400, json={"limit": 2, "cursor": first["next_cursor"]})


def test_listing_part_of_an_asset(store):
    store.w.grant(store.pid, "READ", store.sid)
    assert store.keys(store.bucket, prefix="hr") == ["hr2/y.txt"]
    assert store.keys(store.bucket, prefix="hr/") == []
    store.w.call("POST", f"/assets/{store.hr}/items/list", store.token, status=400, json={"prefix": "a"})


def test_core_refuses_a_plugin_that_lists_too_much(store):
    store.w.grant(store.pid, "READ", store.bucket)
    store.plugin.leak = True
    r = store.w.call("POST", f"/assets/{store.bucket}/items/list", store.token, status=502, json={})
    assert "hr" not in json.dumps(r)


def test_missing_and_changed_assets(store):
    store.w.grant(store.pid, "READ", store.hr)
    assert store.get(store.hr, "hr/list.txt", expected_generation=2).json()["error"]["details"]["reason"] == "version_changed"
    store.scan(ALL[0])
    assert store.get(store.hr, "hr/list.txt").json()["error"]["details"]["reason"] == "missing"


@pytest.mark.parametrize("prefix", ["hr", "/hr/", "a//b/", "a/../b/", "a\\b/", "/"])
def test_unclear_prefixes_are_refused(prefix):
    assert "prefix must end" in validate_scan([scope("b", prefix=prefix)], {})


# --- content ---


def test_download(store):
    store.w.grant(store.pid, "READ", store.bucket)
    r = store.get(store.bucket, "a.txt")
    assert (r.content, r.headers["content-length"], r.headers["datyvia-item-version"]) == (b"public", "6", '"v1"')
    assert r.headers["content-disposition"] == "attachment" and r.headers["x-content-type-options"] == "nosniff"
    assert (r.headers["datyvia-generation"], r.headers["datyvia-schema-version"]) == ("1", "1")
    assert store.get(store.bucket, "z.txt").content == b"" and store.plugin.closed == 2
    end, start = store.audit()
    assert (end["phase"], end["detail"]["status"], end["detail"]["bytes"]) == ("outcome", "ok", 0)
    assert start["detail"]["key_sha256"] == hashlib.sha256(b"z.txt").hexdigest() and start["detail"]["key"] == "z.txt"
    assert store.w.call("GET", f"/assets/{store.bucket}/capabilities")["operations"]["download"]["max_bytes"] == 25 * 2**20


def test_key_text_can_be_kept_out_of_the_audit(store):
    store.w.rt.connector._record_query_text = False
    store.w.grant(store.pid, "READ", store.bucket)
    store.get(store.bucket, "a.txt")
    assert "a.txt" not in json.dumps(store.audit())


@pytest.mark.parametrize("known", [True, False])
def test_size_limit(store, known):
    store.w.grant(store.pid, "READ", store.bucket)
    store.w.rt.connector._limits = Limits(max_download_bytes=10)
    store.plugin.items["big"] = b"x" * 11
    sent = []
    store.plugin.chunks = lambda data: (sent.append(i) or data[i:i + 4] for i in range(0, len(data), 4))
    if known:
        e = store.get(store.bucket, "big").json()["error"]
        assert e["code"] == "LIMIT_EXCEEDED" and e["details"] == {"reason": "too_large", "size": 11, "max_bytes": 10}
        assert sent == []  # refused before reading any content
    else:
        store.plugin.size = lambda data: None
        assert len(store.get(store.bucket, "big").content) == 8  # stops at the last chunk that fits
    assert store.plugin.closed == 1 and store.audit(1)[0]["detail"]["error"] == "LIMIT_EXCEEDED"


@pytest.fixture
def served(store):
    """The same store behind a real server, because only a real connection can break."""
    store.w.grant(store.pid, "READ", store.bucket)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(create_app(store.w.rt, scheduler=False), port=port, log_level="critical", lifespan="off"))
    thread = threading.Thread(target=server.run)
    thread.start()
    while not server.started:
        time.sleep(0.01)
    with httpx.Client(base_url=f"http://127.0.0.1:{port}/v1", timeout=5,
                      headers={"Authorization": f"Bearer {store.token}"}) as http:
        yield store, lambda key: http.stream("POST", f"/assets/{store.bucket}/items/download", json={"key": key})
    server.should_exit = True
    thread.join(10)


def ended(store):
    """The last outcome, once it has been written."""
    for _ in range(300):
        last = store.audit(1)[0]
        if last["phase"] == "outcome":
            assert store.plugin.closed == 1
            return last["detail"]
        time.sleep(0.01)
    raise AssertionError("the download never ended")


def test_source_that_breaks_off_is_noticed_by_the_caller(served):
    store, stream = served

    def broken(data):
        yield data[:4]
        raise OSError("SECRET detail")
    store.plugin.chunks = broken
    with pytest.raises(httpx.RemoteProtocolError):
        with stream("a.txt") as r:
            r.read()
    assert ended(store)["error"] == "SOURCE_ERROR" and "SECRET" not in json.dumps(store.audit())


def test_item_shorter_than_promised_is_an_error(served):
    store, stream = served
    store.plugin.size = lambda data: len(data) + 5
    with pytest.raises(httpx.RemoteProtocolError):
        with stream("a.txt") as r:
            r.read()
    assert ended(store)["error"] == "SOURCE_ERROR"


def test_caller_that_leaves_stops_the_source(served):
    store, stream = served
    read = []

    def endless(data):
        while len(read) < 5000:
            read.append(1)
            time.sleep(0.001)
            yield b"x" * 4000
    store.plugin.chunks, store.plugin.size = endless, lambda data: None
    with stream("a.txt") as r:
        next(r.iter_raw())
    assert ended(store)["status"] == "cancelled" and len(read) < 2000


def test_caller_that_stops_reading_is_cut_off(served):
    store, stream = served
    store.w.rt.connector._limits = Limits(download_seconds=0.5)
    store.plugin.size = lambda data: None
    read = []
    store.plugin.chunks = lambda data: (read.append(1) or b"x" * 65536 for _ in range(300))
    with stream("a.txt") as r:
        body = r.iter_raw()  # kept, because dropping it would close the connection
        next(body)
        assert ended(store)["status"] == "timeout"
    assert len(read) < 300  # it waited for the caller instead of reading everything


# --- settings ---


def test_changed_settings_keep_the_assets(store):
    w = store.w
    w.grant(store.pid, "MANAGE", store.sid)
    w.call("PATCH", f"/sources/{store.sid}", store.token, status=403, json={"config": {"x": 1}})
    w.call("PATCH", f"/sources/{store.sid}", status=400, json={"config": {"nope": 1}})
    w.call("PATCH", f"/sources/{store.sid}", status=204, json={"config": {"x": 2}})
    store.scan()
    assert store.plugin.connected == [{}, {"x": 2}]
    assert w.id("b", source="files") == store.bucket


def test_tables_have_no_items(world):
    from memory_plugin import table
    sid = world.source(table("s", "a"))
    pid, token = world.principal("x")
    world.grant(pid, "READ", sid)
    for op, body in (("list", {}), ("stat", {"key": "k"}), ("download", {"key": "k"})):
        world.call("POST", f"/assets/{world.id('s', 'a')}/items/{op}", token, status=422, json=body)
