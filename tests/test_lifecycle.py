"""Missing, replaced and changed assets, and the metadata-only contract."""

import json
import sqlite3
import threading

import pytest
from memory_plugin import table

from datyvia.core.models import AssetDescriptor
from datyvia.platform.db import SCHEMA, Database

BOX = AssetDescriptor(kind="container", path=["s"])
OPS = {"read": {}, "sample": {}, "profile": {}, "search": {"mode": "keyword", "text": "x"}, "retrieve": {"key": {"id": "1"}}}


def t(name="a", native="1", rows=(("1", "ann"),), fields=("id", "name")):
    padded = [[*r, *["-"] * len(fields)][:len(fields)] for r in rows]
    return table("s", name, native_id=native, rows=padded, fields=fields)


def rescan(w, sid, *assets, status=200):
    w.plugin.assets = [BOX, *assets]
    position = w.call("GET", "/changes?limit=1000")["position"]
    w.call("POST", f"/sources/{sid}/scan", status=status)
    return w.events(position)


@pytest.fixture
def ctx(world):
    """One table, and an agent holding a direct READ grant on it."""
    sid = world.source(t())
    pid, token = world.principal("agent")
    a = world.id("s", "a")
    world.grant(pid, "READ", a)
    return world, sid, a, token


def mark(w, a):
    w.call("PATCH", f"/assets/{a}/metadata", json={"sensitive": True})


def can_read(w, a, token):
    r = w.http.post(f"/v1/assets/{a}/read", headers={"Authorization": f"Bearer {token}"}, json={})
    assert r.status_code in (200, 403), r.text
    return r.status_code == 200


def version(w, a):
    asset = w.call("GET", f"/assets/{a}")
    return {"generation": asset["generation"], "schema_version": asset["schema_version"]}


# --- missing assets ---


@pytest.mark.parametrize("op", OPS)
def test_missing_asset_never_reaches_the_source(ctx, op):
    w, sid, a, token = ctx
    rescan(w, sid)
    r = w.call("POST", f"/assets/{a}/{op}", token, status=409, json=OPS[op])
    assert r["error"]["code"] == "STALE_METADATA" and w.plugin.calls == 0
    entry = w.call("GET", "/audit?limit=1")[0]
    assert (entry["phase"], entry["detail"]["error"]) == ("rejected", "STALE_METADATA")


def test_missing_asset_can_still_be_browsed(ctx):
    w, sid, a, token = ctx
    rescan(w, sid)
    assert w.call("GET", f"/assets/{a}", token)["status"] == "missing"
    assert w.call("GET", f"/assets/{a}/capabilities", token)["operations"] == {}
    assert w.call("GET", f"/assets/{a}/history", token)
    _, stranger = w.principal("stranger")
    w.call("POST", f"/assets/{a}/read", stranger, status=404, json={})  # existence is not revealed


def test_restored_asset_is_readable_again(ctx):
    w, sid, a, token = ctx
    rescan(w, sid)
    assert rescan(w, sid, t()) == ["restored"]
    assert version(w, a)["generation"] == 1 and can_read(w, a, token)


def test_return_without_native_id_is_a_new_generation(world):
    sid = world.source(t(native=None))
    a = world.id("s", "a")
    rescan(world, sid)
    assert rescan(world, sid, t(native=None)) == ["restored", "recreated"]
    assert version(world, a)["generation"] == 2


# --- replaced and changed assets ---


def test_ordinary_asset_keeps_access(ctx):
    """Nightly rebuilds must not lock anyone out."""
    w, sid, a, token = ctx
    assert rescan(w, sid, t(native="2", fields=("id", "name", "extra"))) == ["recreated", "schema_changed"]
    assert version(w, a) == {"generation": 2, "schema_version": 2}
    assert can_read(w, a, token)


@pytest.mark.parametrize("change,reason", [
    (dict(native="2"), "replaced"), (dict(fields=("id", "name", "passport")), "passport")])
def test_sensitive_change_pauses_reading_until_approved(ctx, change, reason):
    w, sid, a, token = ctx
    mark(w, a)
    assert can_read(w, a, token)
    assert "review_required" in rescan(w, sid, t(**change))
    assert not can_read(w, a, token)
    asset = w.call("GET", f"/assets/{a}")
    assert reason in asset["review_required"][0]
    assert rescan(w, sid, t(**change)) == [] and not can_read(w, a, token)  # another scan does not clear it
    w.call("POST", f"/assets/{a}/approve", token, status=403, json=version(w, a))
    w.call("POST", f"/assets/{a}/approve", status=204, json=version(w, a))
    assert can_read(w, a, token)
    assert "approve" in [e["operation"] for e in w.call("GET", "/audit?limit=10")]


def test_harmless_sensitive_changes_do_not_pause(ctx):
    w, sid, a, token = ctx
    mark(w, a)
    assert rescan(w, sid, t(fields=("id",))) == ["schema_changed"]  # a field was removed
    assert rescan(w, sid, t(name="b", fields=("id",))) == ["renamed"]
    assert can_read(w, a, token)


def test_approval_must_name_the_version_reviewed(ctx):
    w, sid, a, token = ctx
    mark(w, a)
    rescan(w, sid, t(native="2"))
    seen = version(w, a)
    rescan(w, sid, t(native="2", fields=("id", "name", "passport")))
    w.call("POST", f"/assets/{a}/approve", status=409, json=seen)
    assert not can_read(w, a, token)


def test_sensitive_by_container_or_lineage_also_pauses(world):
    w = world
    sid = w.source(t(), t("v", "5"))
    w.plugin.lineage = [(["s", "a"], ["s", "v"])]
    rescan(w, sid, t(), t("v", "5"))
    v = w.id("s", "v")
    pid, token = w.principal("agent")
    w.grant(pid, "READ", v)
    mark(w, w.id("s", "a"))
    assert can_read(w, v, token)
    rescan(w, sid, t(), t("v", "6"))
    assert not can_read(w, v, token)


def test_cursor_and_profile_end_with_their_version(ctx):
    w, sid, a, token = ctx
    rows = [("1", "x"), ("2", "y")]
    rescan(w, sid, t(rows=rows))
    cursor = w.call("POST", f"/assets/{a}/read", token, json={"limit": 1})["next_cursor"]
    _, asset = w.rt.catalog.resolve_and_authorize(w.rt.identity.authenticate(token), "READ", a)
    w.rt.catalog.save_profile(asset, {"rows": []})
    has_profile = lambda: "profile" in w.call("GET", f"/assets/{a}", token)["facets"]
    assert has_profile()
    rescan(w, sid, t(native="2", rows=rows))
    assert not has_profile()
    w.rt.catalog.save_profile(asset, {"rows": []})  # finished late, for the old generation
    assert not has_profile()
    w.call("POST", f"/assets/{a}/read", token, status=400, json={"limit": 1, "cursor": cursor})


# --- overlapping scans ---


def overlap(world, sid, slow):
    """Start `slow`, let a newer scan finish first, then let `slow` finish."""
    started, release, result = threading.Event(), threading.Event(), {}

    class Slow:
        def discover(self, source):
            started.set()
            release.wait(5)
            return slow()

    class Fast:
        def discover(self, source):
            return [BOX, t(), t("b", "7")], []

    def run():
        try:
            result["value"] = world.rt.catalog.scan(sid, Slow())
        except Exception as e:
            result["error"] = e
    thread = threading.Thread(target=run)
    thread.start()
    started.wait(5)
    world.rt.catalog.scan(sid, Fast())
    release.set()
    thread.join(5)
    return result


def test_older_scan_cannot_overwrite_newer(world):
    sid = world.source(t())
    assert overlap(world, sid, lambda: ([BOX, t()], []))["value"] == {"superseded": 1}
    assert world.call("GET", f"/assets/{world.id('s', 'b')}")["status"] == "active"
    assert rescan(world, sid, t(), t("b", "7")) == []


def test_older_failure_does_not_hide_newer_success(world):
    from datyvia.core.errors import SourceUnavailable
    sid = world.source(t())

    def fail():
        raise SourceUnavailable("asleep")
    assert "error" in overlap(world, sid, fail)
    assert world.call("GET", "/sources")[0]["last_scan_status"] == "ok"


# --- metadata only ---


@pytest.mark.parametrize("bad", [
    {"native_properties": {"rows": [["1", "SECRET-ROW"]]}}, {"native_properties": {"known": [{"id": "SECRET-ROW"}]}},
    {"facets": {"profile": {"rows": ["SECRET-ROW"]}}}, {"facets": {"samples": {"x": "SECRET-ROW"}}}])
def test_scan_refuses_data_in_metadata(world, bad):
    world.plugin.manifest = world.plugin.manifest.model_copy(update={"native_properties": {"known": "x"}})
    sid = world.source(t())
    assert rescan(world, sid, t(), AssetDescriptor(kind="table", path=["s", "bad"], **bad), status=502) == []
    assert "SECRET-ROW" not in json.dumps(world.call("GET", "/sources"))


def test_plugin_may_add_its_own_facet(world):
    sid = world.source(t())
    rescan(world, sid, AssetDescriptor(kind="table", path=["s", "x"], facets={"acme.graph": {"nodes": 3}}))
    assert world.call("GET", f"/assets/{world.id('s', 'x')}")["facets"]["acme.graph"] == {"nodes": 3}


def test_browse_never_shows_rows(world):
    sid = world.source(t(rows=[("1", "SECRET-ROW")]))
    pid, token = world.principal("agent")
    world.grant(pid, "BROWSE", sid)
    a = world.id("s", "a")
    for path in (f"/assets/{a}", "/assets", f"/assets/{a}/history", "/changes", f"/sources/{sid}/children"):
        assert "SECRET-ROW" not in json.dumps(world.call("GET", path, token))


# --- upgrading an existing catalog ---


def test_old_catalog_is_upgraded(tmp_path):
    path = tmp_path / "old.db"
    old = sqlite3.connect(path)
    old.executescript(SCHEMA + """
      INSERT INTO sources (id,name,plugin,config,secret_refs) VALUES ('src_1','s','memory','{}','{}');
      INSERT INTO assets VALUES ('ast_1','src_1',NULL,'table','a','["a"]',NULL,'{}','{}','active','t','t');
      INSERT INTO schema_versions VALUES ('ast_1',1,'{}','t'), ('ast_1',2,'{}','t');""")
    old.close()
    for _ in range(2):  # opening it again changes nothing
        db = Database(path)
        row = db.one("SELECT generation, schema_version, review FROM assets")
        assert tuple(row) == (1, 2, None)
        db.close()
