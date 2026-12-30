"""Changes that could expose sensitive data through timing, views or renames."""

import threading

import psycopg
import pytest
from conftest import World
from memory_plugin import table
from test_lifecycle import can_read, mark, rescan, reviewed, t, version

from datyvia.core.metadata import validate_scan
from datyvia.core.models import AssetDescriptor
from datyvia.plugins.postgres import PostgresPlugin

OPS = {"read": {}, "sample": {}, "profile": {}, "retrieve": {"key": {"id": 1}}}


@pytest.fixture
def ctx(world):
    """A sensitive table, a view over it, a view over that, and one agent who may read all three."""
    w = world
    sid = w.source(t(), t("v", "5"), t("w", "6"))
    w.plugin.lineage = [(["s", "a"], ["s", "v"]), (["s", "v"], ["s", "w"])]
    rescan(w, sid, t(), t("v", "5"), t("w", "6"))
    pid, token = w.principal("agent")
    ids = {n: w.id("s", n) for n in "avw"}
    for i in ids.values():
        w.grant(pid, "READ", i)
    mark(w, ids["a"])
    assert all(can_read(w, i, token) for i in ids.values())
    return w, sid, ids, token


# --- one decision, one version ---


@pytest.mark.parametrize("change", ["replaced", "missing", "revoked", "source removed"])
def test_nothing_changes_between_permission_and_lookup(ctx, change):
    """Another process commits right after the permission check. The request must
    still get the version that was checked."""
    w, sid, ids, token = ctx
    gov, original = w.rt.catalog.governance, w.rt.catalog.governance.require
    threads = []

    def commit():
        if change == "revoked":
            w.rt.db.run("DELETE FROM grants")
        elif change == "source removed":
            w.rt.db.run("DELETE FROM sources")
        else:
            w.plugin.assets = w.plugin.assets[:1] + ([t(native="2")] if change == "replaced" else [])
            w.plugin.lineage = []
            w.rt.catalog.scan(sid, w.rt.connector)

    def interleaved(caller, privilege, target):
        original(caller, privilege, target)
        if privilege == "READ" and not threads:
            threads.append(threading.Thread(target=commit))
            threads[0].start()
            threads[0].join(0.3)  # long enough to finish, unless it has to wait
    gov.require = interleaved
    caller = w.rt.identity.authenticate(token)
    _, asset = w.rt.catalog.resolve_and_authorize(caller, "READ", ids["a"])
    assert (asset.generation, asset.status) == (1, "active")
    threads[0].join(5)
    gov.require = original
    r = w.http.post(f"/v1/assets/{ids['a']}/read", headers={"Authorization": f"Bearer {token}"}, json={})
    assert r.status_code == {"replaced": 403, "missing": 409}.get(change, 404)


# --- views ---


def test_replaced_table_pauses_every_view_over_it(ctx):
    w, sid, ids, token = ctx
    rescan(w, sid, t(native="2"), t("v", "5"), t("w", "6"))
    calls = w.plugin.calls
    assert not any(can_read(w, i, token) for i in ids.values())
    assert w.plugin.calls == calls  # the source was never contacted
    view = w.call("GET", f"/assets/{ids['w']}")
    assert view["review_required"] == [] and view["paused_by"] == [ids["a"]] and not view["can_read"]
    w.call("POST", f"/assets/{ids['a']}/approve", status=204, json=reviewed(w, ids["a"]))
    assert all(can_read(w, i, token) for i in ids.values())


def test_paused_view_does_not_name_a_hidden_table(ctx):
    w, sid, ids, _ = ctx
    pid, token = w.principal("view-only")
    w.grant(pid, "READ", ids["v"])
    rescan(w, sid, t(native="2"), t("v", "5"), t("w", "6"))
    view = w.call("GET", f"/assets/{ids['v']}", token)
    assert view["paused_by"] == [] and not view["can_read"]
    assert ids["a"] not in w.http.post(f"/v1/assets/{ids['v']}/read",
                                       headers={"Authorization": f"Bearer {token}"}, json={}).text


def test_old_approval_does_not_settle_a_new_review(world):
    """The view moves from one sensitive table to another, so neither its version nor the reason changes."""
    w = world
    tables = [t("b1", "1"), t("b2", "2"), t("v", "5")]
    sid = w.source(*tables)
    pid, token = w.principal("agent")
    v = w.id("s", "v")
    w.grant(pid, "READ", v)
    for name in ("b1", "b2", "v"):
        mark(w, w.id("s", name))
    w.plugin.lineage = [(["s", "b1"], ["s", "v"])]
    rescan(w, sid, *tables)
    first = reviewed(w, v)
    assert rescan(w, sid, *tables) == [] and reviewed(w, v) == first  # nothing new, so still the same review
    w.plugin.lineage = [(["s", "b2"], ["s", "v"])]
    rescan(w, sid, *tables)
    second = reviewed(w, v)
    assert version(w, v) == {k: first[k] for k in ("generation", "schema_version")}
    w.call("POST", f"/assets/{v}/approve", status=409, json=first)
    w.call("POST", f"/assets/{v}/approve", status=409, json={**second, "review_id": None})
    w.call("POST", f"/assets/{v}/approve", status=400, json=version(w, v))  # leaving it out is no way around
    assert not can_read(w, v, token)
    w.call("POST", f"/assets/{v}/approve", status=204, json=second)
    assert can_read(w, v, token) and w.call("GET", f"/assets/{v}")["review_id"] is None
    assert next(e for e in w.call("GET", "/audit?limit=9") if e["operation"] == "approve")["detail"]["review_id"] == second["review_id"]


def test_view_that_starts_using_sensitive_data_is_paused(world):
    w = world
    sid = w.source(t(), t("v", "5"))
    pid, token = w.principal("agent")
    v = w.id("s", "v")
    w.grant(pid, "READ", v)
    mark(w, w.id("s", "a"))
    assert can_read(w, v, token)  # an ordinary view so far
    w.plugin.lineage = [(["s", "a"], ["s", "v"])]
    assert rescan(w, sid, t(), t("v", "5")) == ["review_required"]
    assert not can_read(w, v, token)
    w.call("POST", f"/assets/{v}/approve", status=204, json=reviewed(w, v))
    assert can_read(w, v, token)
    assert rescan(w, sid, t(), t("v", "5")) == [] and can_read(w, v, token)


def test_lineage_cycle_ends(ctx):
    w, sid, ids, token = ctx
    w.plugin.lineage.append((["s", "w"], ["s", "a"]))
    rescan(w, sid, t(native="2"), t("v", "5"), t("w", "6"))
    assert not can_read(w, ids["w"], token)


# --- a scan never removes protection ---


def test_swapped_out_table_and_its_view_stay_sensitive(world):
    """Pipelines rename the old table away and put a new one in its place. The
    view follows the old table."""
    w = world
    sid = w.source(t(), t("v", "5"))
    w.plugin.lineage = [(["s", "a"], ["s", "v"])]
    rescan(w, sid, t(), t("v", "5"))
    pid, token = w.principal("agent")
    w.grant(pid, "READ", sid)  # inherited, so never enough for sensitive data
    mark(w, w.id("s", "a"))
    w.plugin.lineage = [(["s", "a_old"], ["s", "v"])]
    assert "sensitivity_kept" in rescan(w, sid, t(native="2"), t("a_old", "1"), t("v", "5"))
    assert not any(can_read(w, w.id("s", n), token) for n in ("a", "a_old", "v"))


def test_view_stays_sensitive_until_someone_decides(ctx):
    w, sid, ids, _ = ctx
    pid, token = w.principal("inherits")
    w.grant(pid, "READ", sid)
    w.plugin.lineage = []  # such as a view that now reads through a function
    kept = rescan(w, sid, t(), t("v", "5"), t("w", "6"))
    assert kept == ["sensitivity_kept"] * 2 and not can_read(w, ids["v"], token)
    w.call("PATCH", f"/assets/{ids['v']}/metadata", json={"sensitive": False})
    assert rescan(w, sid, t(), t("v", "5"), t("w", "6")) == []  # the decision holds
    assert can_read(w, ids["v"], token)


# --- metadata ---


@pytest.mark.parametrize("facets", [
    {"statistics": {"estimated_rows": "12"}},
    {"schema": {"origin": "declared", "fields": [
        {"name": "id", "type": "string", "native_type": "s", "nullable": "yes"}]}},
    {"acme.x": {"rows": [["SECRET-ROW"]]}}])
def test_loose_types_and_custom_facets_are_refused(facets):
    problem = validate_scan([AssetDescriptor(kind="table", path=["a"], facets=facets)], {})
    assert problem and "SECRET" not in problem


def test_profile_and_can_read_follow_the_asset(world):
    w = world
    sid = w.source(t())
    pid, token = w.principal("agent")
    a = w.id("s", "a")
    w.grant(pid, "READ", a)
    look = lambda: (lambda m: (m["can_read"], "profile" in m["facets"]))(w.call("GET", f"/assets/{a}", token))
    caller = w.rt.identity.authenticate(token)
    _, old = w.rt.catalog.resolve_and_authorize(caller, "READ", a)
    w.rt.catalog.save_profile(old, {"rows": []})
    assert look() == (True, True)
    rescan(w, sid)
    assert look() == (False, False)
    rescan(w, sid, t(native="2"))
    _, new = w.rt.catalog.resolve_and_authorize(caller, "READ", a)
    w.rt.catalog.save_profile(new, {"rows": []})
    w.rt.catalog.save_profile(old, {"rows": []})  # an older run that finished late
    assert look() == (True, True)


# --- replaced in the source, but not scanned yet ---


@pytest.fixture
def live(pg_dsn, tmp_path, monkeypatch):
    monkeypatch.setenv("LIVE_DSN", pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as db:
        db.execute("""DROP SCHEMA IF EXISTS "ex.p%" CASCADE; CREATE SCHEMA "ex.p%"; SET search_path TO "ex.p%";
                      CREATE TABLE "t'1" (id int PRIMARY KEY); INSERT INTO "t'1" VALUES (1)""")
        w = World(tmp_path, {"postgres": PostgresPlugin()})
        sid = w.call("POST", "/sources", status=201, json={
            "name": "pg", "plugin": "postgres", "secrets": {"dsn": "env:LIVE_DSN"}})["source_id"]
        w.call("POST", f"/sources/{sid}/scan")
        a = w.id("ex.p%", "t'1", source="pg")
        pid, token = w.principal("agent")
        w.grant(pid, "READ", a)
        yield w, db, a, token
        w.rt.close()


@pytest.mark.parametrize("op", OPS)
def test_postgres_notices_a_replacement_before_any_scan(live, op):
    w, db, a, token = live
    mark(w, a)
    w.call("POST", f"/assets/{a}/{op}", token, json=OPS[op])
    db.execute("""DROP TABLE "t'1"; CREATE TABLE "t'1" (id int PRIMARY KEY); INSERT INTO "t'1" VALUES (1)""")
    r = w.call("POST", f"/assets/{a}/{op}", token, status=409, json=OPS[op])
    assert r["error"]["code"] == "STALE_METADATA"


def test_ordinary_postgres_table_keeps_working_after_a_rebuild(live):
    w, db, a, token = live
    db.execute("""DROP TABLE "t'1"; CREATE TABLE "t'1" (id int PRIMARY KEY); INSERT INTO "t'1" VALUES (7)""")
    assert w.call("POST", f"/assets/{a}/read", token, json={})["rows"] == [[7]]
