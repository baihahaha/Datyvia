"""The S3 plug-in against a real S3-compatible server."""

import os
import shutil

import pytest
from conformance import check_discovery
from conftest import World
from object_store import OWNER, READER, client, running

from datyvia.core.errors import InvalidRequest, SourceDenied, SourceError, SourceUnavailable
from datyvia.core.models import Limits, ListItemsRequest, ResolvedAsset
from datyvia.plugins.s3 import S3Plugin

pytestmark = pytest.mark.xdist_group("s3")  # one server for all of them
ODD = ["sp ace/ü/日本.txt", "q?&=+%20#.txt", "nl\nx", "%2e%2e/x", "a-b.txt", "a/b.txt", "\U0001F600"]


@pytest.fixture(scope="module")
def endpoint(tmp_path_factory):
    binary = os.environ.get("DATYVIA_SEAWEEDFS") or shutil.which("weed")
    if not binary:
        if os.environ.get("DATYVIA_REQUIRE_S3"):
            pytest.fail("SeaweedFS is required here but not installed")
        pytest.skip("SeaweedFS is not installed")
    with running(binary, tmp_path_factory.mktemp("s3")) as url:
        owner = client(url, OWNER)
        for bucket in ("docs", "many", "gone"):
            owner.create_bucket(Bucket=bucket)
        for key in ("a.txt", "hr/list.txt", "hr/pay/x.txt", "hr2/y.txt", *ODD):
            owner.put_object(Bucket="docs", Key=key, Body=key.encode(), ContentType="text/plain")
        owner.put_object(Bucket="docs", Key="empty", Body=b"")
        owner.put_object(Bucket="docs", Key="big", Body=b"x" * 300_000)
        for i in range(25):
            owner.put_object(Bucket="many", Key=f"{'secret/' if 5 <= i < 20 else 'z' if i >= 20 else 'a'}{i:02}", Body=b"1")
        yield url


@pytest.fixture
def world(endpoint, tmp_path, monkeypatch):
    monkeypatch.setenv("K", READER["access_key_id"])
    monkeypatch.setenv("S", READER["secret_access_key"])
    w = World(tmp_path, {"s3": S3Plugin()})
    w.pid, w.token = w.principal("agent")

    def add(scopes, name="files"):
        sid = w.call("POST", "/sources", status=201, json={
            "name": name, "plugin": "s3", "config": {"endpoint": endpoint, "scopes": scopes},
            "secrets": {"access_key_id": "env:K", "secret_access_key": "env:S"}})["source_id"]
        w.call("POST", f"/sources/{sid}/scan")
        w.grant(w.pid, "READ", sid)
        return sid
    w.add = add
    w.items = lambda asset, **body: w.call("POST", f"/assets/{asset}/items/list", w.token, json=body)
    w.get = lambda asset, key, **body: w.http.post(f"/v1/assets/{asset}/items/download", json={"key": key, **body},
                                                   headers={"Authorization": f"Bearer {w.token}"})
    yield w
    w.rt.close()


def every(w, asset, **body):
    keys, cursor = [], None
    while True:
        page = w.items(asset, cursor=cursor, **body)
        keys += [i["key"] for i in page["items"]]
        cursor = page["next_cursor"]
        if not cursor:
            return keys


def test_catalog_holds_scopes_and_not_files(world):
    sid = world.add("docs, docs/hr/, docs/hr/pay/, docs/empty-so-far/, many/secret/")
    found = world.call("GET", f"/assets?source_id={sid}")["assets"]
    assert sorted((a["kind"], *a["locator"]["path"]) for a in found) == [
        ("container", "many"), ("object_group", "docs", "empty-so-far/"), ("object_group", "docs", "hr/"),
        ("object_group", "docs", "hr/", "hr/pay/"), ("object_group", "many", "secret/"), ("object_store", "docs")]
    assert world.call("POST", f"/sources/{sid}/scan") == {"assets": 6}  # no false changes
    assert world.call("GET", f"/assets/{world.id('many', source='files')}/capabilities")["operations"] == {}


def test_discovery_cost_does_not_depend_on_the_files(endpoint):
    """One request for each scope, each for a single key."""
    session = S3Plugin().connect({"endpoint": endpoint, "scopes": "many,docs"}, READER)
    asked = []
    session._s3.meta.events.register("before-parameter-build.s3", lambda params, model, **_: asked.append((model.name, params["MaxKeys"])))
    check_discovery(S3Plugin(), session.discover(None).assets)
    assert asked == [("ListObjectsV2", 1)] * 2
    session.close()


def test_list_stat_and_download(world):
    world.add("docs")
    docs = world.id("docs", source="files")
    keys = every(world, docs, limit=3)
    assert len(keys) == len(set(keys)) == 13 and set(ODD) <= set(keys)
    for key in ODD:
        assert world.get(docs, key).content == key.encode()
    item = next(i for i in world.items(docs)["items"] if i["key"] == "a.txt")
    stat = world.call("POST", f"/assets/{docs}/items/stat", world.token, json={"key": "a.txt"})["item"]
    assert (stat["size"], stat["version"], stat["content_type"][:10]) == (5, item["version"], "text/plain")
    assert world.get(docs, "empty").content == b"" and len(world.get(docs, "big").content) == 300_000
    assert world.get(docs, "none").status_code == 404


def test_changed_item_is_noticed(world, endpoint):
    world.add("docs")
    docs = world.id("docs", source="files")
    owner = client(endpoint, OWNER)
    owner.put_object(Bucket="docs", Key="hr2/y.txt", Body=b"one")
    version = world.call("POST", f"/assets/{docs}/items/stat", world.token, json={"key": "hr2/y.txt"})["item"]["version"]
    assert world.get(docs, "hr2/y.txt", version=version).content == b"one"
    owner.put_object(Bucket="docs", Key="hr2/y.txt", Body=b"two")
    e = world.get(docs, "hr2/y.txt", version=version).json()["error"]
    assert (e["code"], e["details"]) == ("STALE_METADATA", {"reason": "item_changed"})


@pytest.mark.parametrize("key", ["hr/list.txt", "/hr/list.txt", "hr//list.txt", "hr\\list.txt", "x/../hr/list.txt"])
def test_protected_prefix_cannot_be_reached_through_its_bucket(world, key):
    world.add("docs,docs/hr/")
    docs, hr = world.id("docs", source="files"), world.id("docs", "hr/", source="files")
    world.call("PATCH", f"/assets/{hr}/metadata", json={"sensitive": True})
    assert world.get(docs, key).status_code == 404 and world.get(hr, "hr/list.txt").status_code == 403
    assert not [k for k in every(world, docs, limit=2) if k.startswith("hr/")]


def test_large_hidden_prefix_is_skipped_in_one_step(world):
    world.add("many,many/secret/")
    many = world.id("many", source="files")
    session = next(iter(world.rt.connector.connections._open.values())).session
    asked = []
    session._s3.meta.events.register("before-parameter-build.s3", lambda params, model, **_: asked.append(model.name))
    assert [i["key"] for i in world.items(many, limit=10)["items"]] == [*(f"a{i:02}" for i in range(5)), *(f"z{i}" for i in range(20, 25))]
    assert len(asked) == 2  # up to the hidden prefix, then after it
    assert every(world, many, limit=5)[-1] == "z24"


class FakeStore:
    """Lists keys like S3 does, or always the same page, and gives up on an endless listing."""

    def __init__(self, keys, stuck=False):
        self.keys, self.stuck, self.calls = sorted(keys), stuck, 0

    def list_objects_v2(self, Bucket, Prefix, MaxKeys, StartAfter=""):
        self.calls += 1
        assert self.calls < 50, "the listing never ends"
        left = [k for k in self.keys if k.startswith(Prefix) and (self.stuck or k > StartAfter)]
        return {"Contents": [{"Key": k} for k in left[:MaxKeys]], "IsTruncated": self.stuck or len(left) > MaxKeys}


def listing(store, reserved, limit):
    session = S3Plugin().connect({"scopes": "b"}, READER)
    session._s3 = store
    asset = ResolvedAsset(asset_id="ast_1", status="active", generation=1, schema_version=1, verify_identity=False,
                          kind="object_store", path=["b"], reserved=reserved,
                          facets={"storage": {"container": "b", "prefix": ""}})
    return session.list_items(asset, ListItemsRequest(limit=limit), Limits())


def test_listing_ends_whatever_the_hidden_keys_are_called():
    last = chr(0x10FFFF)
    hidden = ["hr/a", f"hr/{last}", *(f"hr/{last}{i}" for i in range(5)), f"hr/{last}{last}{last}"]
    page = listing(FakeStore(["a", *hidden, "z"]), ["hr/"], 1)
    assert [i.key for i in page.items] == ["a"] and page.next_cursor
    assert [i.key for i in listing(FakeStore(["a", *hidden, "z"]), ["hr/"], 2).items] == ["a", "z"]


def test_store_that_repeats_a_page_is_refused():
    with pytest.raises(SourceError, match="in order"):
        listing(FakeStore(["a", "b"], stuck=True), [], 5)


def test_deleted_bucket_becomes_missing(world, endpoint):
    sid = world.add("docs,gone")
    owner = client(endpoint, OWNER)
    owner.delete_bucket(Bucket="gone")
    try:
        world.call("POST", f"/sources/{sid}/scan")
        assert world.call("GET", f"/assets/{world.id('gone', source='files')}")["status"] == "missing"
    finally:
        owner.create_bucket(Bucket="gone")


def test_errors_do_not_reveal_the_key(endpoint):
    session = S3Plugin().connect({"endpoint": endpoint, "scopes": "docs"}, {**READER, "secret_access_key": "wrong-secret"})
    with pytest.raises(SourceDenied) as e:
        session.discover(None)
    assert "wrong-secret" not in str(e.value) and "reader" not in str(e.value)


def test_unreachable_server():
    session = S3Plugin().connect({"endpoint": "http://127.0.0.1:1", "scopes": "docs"}, READER)
    with pytest.raises(SourceUnavailable):
        session.discover(None)


@pytest.mark.parametrize("config", [
    {}, {"scopes": ""}, {"scopes": "docs/hr"}, {"scopes": "docs//hr/"}, {"scopes": "docs/a/../b/"}, {"scopes": "/x/"},
    {"scopes": [1]}, {"scopes": "docs", "endpoint": "http://example.com"}, {"scopes": "docs", "endpoint": "ftp://x"},
    {"scopes": "docs", "endpoint": "https://user:pass@example.com"}])
def test_bad_settings_are_refused(config):
    with pytest.raises(InvalidRequest):
        S3Plugin().validate_config(config)
