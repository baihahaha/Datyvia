"""A source whose settings or secrets change: nothing is read until a scan has seen the result."""

import sqlite3
import threading

import pytest
from conftest import World
from memory_plugin import MemoryPlugin, MemorySession
from test_lifecycle import BOX, can_read, mark, rescan, reviewed, t, version

from datyvia.api.app import changed_sources
from datyvia.core.errors import InvalidRequest
from datyvia.core.models import ResultPage
from datyvia.plugins.astra import AstraPlugin
from datyvia.plugins.postgres import PostgresPlugin
from datyvia.plugins.s3 import S3Plugin
from datyvia.plugins.trino import TrinoPlugin


class Places(MemoryPlugin):
    """The setting `place` leads somewhere else, `view` does not. Rows name the place they come from."""

    manifest = MemoryPlugin.manifest.model_copy(update={"config": {"place": "where", "view": "how"}})

    def __init__(self):
        super().__init__()
        self.opened, self.closed, self.during = [], [], None

    def target(self, config, secrets):
        return config.get("place", "old")

    def connect(self, config, secrets):
        self.opened.append((config.get("place", "old"), secrets["password"]))
        return PlaceSession(self, config.get("place", "old"))


class PlaceSession(MemorySession):
    def __init__(self, plugin, place):
        super().__init__(plugin)
        self.place = place

    def read(self, asset, req, limits):
        page = super().read(asset, req, limits)
        if self.p.during:
            self.p.during()
        return ResultPage(fields=page.fields, rows=[[self.place for _ in r] for r in page.rows])

    def close(self):
        self.p.closed.append(self.place)


@pytest.fixture
def ctx(tmp_path):
    plugin = Places()
    w = World(tmp_path, {"memory": plugin})
    w.plugin, w.env = plugin, tmp_path / "test.env"
    sid = w.source(t())
    pid, token = w.principal("agent")
    a = w.id("s", "a")
    w.grant(pid, "READ", a)
    yield w, sid, a, token
    w.rt.close()


def configure(w, sid, **config):
    w.call("PATCH", f"/sources/{sid}", status=204, json={"config": config})


def refused(w, a, token):
    e = w.call("POST", f"/assets/{a}/read", token, status=409, json={})["error"]
    return e["code"] == "STALE_METADATA" and e["details"] == {"reason": "source_changed"}


def rows(w, a, token, **body):
    return w.call("POST", f"/assets/{a}/read", token, json=body)["rows"]


@pytest.mark.parametrize("config", [{"place": "new"}, {"view": "other"}])
def test_nothing_is_read_before_the_scan(ctx, config):
    w, sid, a, token = ctx
    pin = {"expected_generation": 1, "expected_schema_version": 1}
    assert rows(w, a, token, **pin) == [["old", "old"]]
    calls, opened = w.plugin.calls, len(w.plugin.opened)
    configure(w, sid, **config)
    assert refused(w, a, token)
    w.call("POST", f"/assets/{a}/sample", token, status=409, json=pin)
    assert (w.plugin.calls, len(w.plugin.opened)) == (calls, opened)  # not even connected
    configure(w, sid)  # taken back, so the last scan is right again
    assert rows(w, a, token, **pin) == [["old", "old"]]


def test_native_query_also_waits(ctx):
    w, sid, a, _ = ctx
    source = w.rt.catalog.source_ref(sid)
    assert w.rt.connector.connections.run(source, lambda s: s.place) == "old"
    configure(w, sid, place="new")
    with pytest.raises(Exception, match="changed"):
        w.rt.connector.connections.run(w.rt.catalog.source_ref(sid), lambda s: s.place)


def test_another_place_is_a_replacement(ctx):
    """Equal names and native IDs, as in a copied database, prove nothing."""
    w, sid, a, token = ctx
    mark(w, a)
    configure(w, sid, place="new")
    assert "recreated" in rescan(w, sid, t())
    assert version(w, a) == {"generation": 2, "schema_version": 1} and not can_read(w, a, token)
    assert "another place" in w.call("GET", f"/assets/{a}")["review_required"][0]
    w.call("POST", f"/assets/{a}/approve", status=204, json=reviewed(w, a))
    assert rows(w, a, token) == [["new", "new"]]


def test_other_settings_keep_the_version(ctx):
    w, sid, a, token = ctx
    mark(w, a)
    configure(w, sid, view="other")
    assert rescan(w, sid, t()) == [] and version(w, a)["generation"] == 1
    assert rows(w, a, token) == [["old", "old"]]


def test_same_native_id_in_another_place_is_not_a_rename(ctx):
    w, sid, a, token = ctx
    mark(w, a)
    configure(w, sid, place="new")
    events = rescan(w, sid, t("b"))
    assert "renamed" not in events and w.id("s", "b") != a
    assert w.call("GET", f"/assets/{w.id('s', 'b')}")["treated_as_sensitive"]  # may be a copy of it
    assert "recreated" in rescan(w, sid, t(), t("b"))  # appears later, with the ID it had in the old place
    assert version(w, a)["generation"] == 2


def test_failed_scan_opens_nothing(ctx):
    w, sid, a, token = ctx
    configure(w, sid, place="new")
    w.plugin.fail_after = 0
    rescan(w, sid, t(), status=503)
    assert refused(w, a, token)


def test_scan_from_before_the_change_does_not_count(ctx):
    w, sid, a, token = ctx
    real = w.rt.connector

    class Slow:
        def discover(self, source):
            found = real.discover(source)
            configure(w, sid, place="new")  # while the scan is running
            return found
    w.rt.catalog.scan(sid, Slow())
    assert refused(w, a, token)


def test_changed_secret(ctx):
    w, sid, a, token = ctx
    assert rows(w, a, token)
    w.env.write_text("MEM_PASSWORD=rotated\n")
    rescan(w, sid, t())  # a scan reads it again, without a restart
    assert w.plugin.opened[-1] == ("old", "rotated") and version(w, a)["generation"] == 1
    assert rows(w, a, token) == [["old", "old"]]
    w.env.write_text("MEM_PASSWORD=again\n")
    w.rt.connector.connections.close()  # like a restart
    assert refused(w, a, token)
    stored = w.rt.db.one("SELECT connection, target FROM sources")
    assert "rotated" not in str(tuple(stored)) and len(stored["connection"]) == 64


def test_scheduler_tries_each_change_once(ctx):
    w, sid, a, _ = ctx
    tried = {}
    assert changed_sources(w.rt, tried) == []
    configure(w, sid, place="new")
    assert changed_sources(w.rt, tried) == [sid]
    assert changed_sources(w.rt, tried) == []  # a failing source is not contacted every minute
    configure(w, sid, place="newer")
    assert changed_sources(w.rt, tried) == [sid]
    w.env.write_text("")
    assert changed_sources(w.rt, tried) == []


def test_running_request_keeps_its_connection(ctx):
    w, sid, a, token = ctx
    inside, go, result = threading.Event(), threading.Event(), []

    def during():
        w.plugin.during = None
        inside.set()
        go.wait(5)
    w.plugin.during = during
    reader = threading.Thread(target=lambda: result.append(rows(w, a, token)))
    reader.start()
    assert inside.wait(5)
    configure(w, sid, place="new")
    rescan(w, sid, t())
    assert w.plugin.closed == []
    go.set()
    reader.join(5)
    assert result == [[["old", "old"]]] and w.plugin.closed == ["old"]


def test_catalog_from_before_needs_a_scan(ctx):
    """An older catalog does not know which settings it was scanned with."""
    w, sid, a, token = ctx
    w.rt.db.run("UPDATE sources SET connection=NULL, target=NULL")
    assert refused(w, a, token) and changed_sources(w.rt, {}) == [sid]
    assert rescan(w, sid, t()) == [] and version(w, a)["generation"] == 1  # no reason to call it replaced
    assert rows(w, a, token)


PG = "postgresql://{}@db.example.com/shop"


@pytest.mark.parametrize("plugin,one,other,same", [
    (PostgresPlugin(), PG.format("a:x"), PG.format("b:y") + "?sslmode=require", True),
    (PostgresPlugin(), PG.format("a:x"), PG.format("a:x").replace("/shop", ":5432/shop"), True),
    (PostgresPlugin(), PG.format("a:x"), PG.format("a:x") + "2", False),
    (PostgresPlugin(), PG.format("a:x"), PG.format("a:x").replace("db.", "copy."), False),
    (PostgresPlugin(), "postgresql://a@h", "postgresql://b@h", False),  # the user names the database
    (TrinoPlugin(), "https://a:x@t.example.com", "https://b:y@t.example.com:443/", True),
    (TrinoPlugin(), "https://a:x@t.example.com", "https://a:x@u.example.com", False)])
def test_place_does_not_depend_on_the_account(plugin, one, other, same):
    name, = plugin.manifest.secrets
    found = [plugin.target({"catalog": "c"}, {name: url}) for url in (one, other)]
    assert (found[0] == found[1]) is same and "x@" not in str(found)


def test_place_of_the_other_plugins():
    astra = [AstraPlugin().target({}, {"endpoint": e, "token": k}) for e, k in (
        ("https://a.example.com", "1"), ("https://a.example.com/", "2"), ("https://b.example.com", "1"))]
    assert astra[0] == astra[1] != astra[2]
    s3 = [S3Plugin().target({"scopes": s, "endpoint": e}, {}) for s, e in (
        ("a", "https://x"), ("a,b", "https://x"), ("a", "https://y"))]
    assert s3[0] == s3[1] != s3[2]
    with pytest.raises(InvalidRequest) as e:
        PostgresPlugin().target({}, {"dsn": "postgresql://u:hunter2@h/x?nope=1"})
    assert "hunter2" not in str(e.value)
