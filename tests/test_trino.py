import json
import os

import httpx
import pytest
import trino_server
from conformance import check_asset, check_discovery, discover_all
from conftest import World

from datyvia.core.errors import (InvalidRequest, SourceDenied, SourceError, SourceTimeout, SourceUnavailable)
from datyvia.core.models import (AssetDescriptor, Limits, NativeQueryRequest, ProfileRequest, ReadRequest,
                                 SampleRequest)
from datyvia.plugins.trino import TrinoPlugin, _literal, _moment

SETUP = """
CREATE SCHEMA shop; CREATE SCHEMA work; CREATE SCHEMA other."odd'na.me"
CREATE TABLE shop.customer (id bigint NOT NULL COMMENT 'the key', name varchar, vip boolean, note varchar) COMMENT 'people'
CREATE TABLE shop.orders (id bigint, total decimal(20,4), at timestamp(6) with time zone, local timestamp(6), day date,
  ratio double, part real, u uuid, raw varbinary, tags array(varchar), extra row(a bigint, b row(c timestamp(6))), m map(varchar, bigint))
CREATE TABLE shop.hidden (secret varchar)
CREATE TABLE other."odd'na.me"."we""ird 's %" ("a b" integer, "per%cent" varchar)
INSERT INTO other."odd'na.me"."we""ird 's %" SELECT n, 'x' || CAST(n AS varchar) FROM UNNEST(sequence(1, 20)) t(n)
INSERT INTO shop.customer SELECT n, 'c' || CAST(n AS varchar), n % 2 = 0, NULL FROM UNNEST(sequence(1, 30)) t(n)
INSERT INTO shop.orders VALUES (9007199254740993, DECIMAL '40.0040', TIMESTAMP '2026-01-02 03:04:05.123456 +08:00',
  TIMESTAMP '2026-01-02 03:04:05', DATE '2026-01-02', nan(), REAL '0.1', UUID '12151fd2-7586-11e9-8f9e-2a86e4085a59', X'00ff',
  ARRAY['a', NULL], ROW(1, ROW(TIMESTAMP '2026-01-02 03:04:05')), MAP(ARRAY['k'], ARRAY[9007199254740993]))
INSERT INTO shop.orders (id, total) SELECT n, n * DECIMAL '1.0001' FROM UNNEST(sequence(1, 20)) t(n)
CREATE VIEW shop.vip AS SELECT id FROM shop.customer WHERE vip
CREATE VIEW shop.vip_orders AS WITH customer AS (SELECT * FROM shop.vip) SELECT o.total FROM shop.orders o JOIN customer USING (id)
CREATE MATERIALIZED VIEW shop.vip_count AS SELECT count(*) AS n FROM shop.vip_orders
REFRESH MATERIALIZED VIEW shop.vip_count
CREATE VIEW shop.on_count AS SELECT n FROM shop.vip_count
CREATE TABLE shop.gone (x integer)
CREATE VIEW shop.broken AS SELECT x FROM shop.gone
DROP TABLE shop.gone
CREATE TABLE other.default.t (a integer)
INSERT INTO other.default.t VALUES 1, 2, 3
"""


def split(script):
    lines, statement = [], ""
    for line in script.replace("; ", "\n").strip().splitlines():
        if not line.startswith("  ") and statement:
            lines.append(statement)
            statement = ""
        statement += line
    return [*lines, statement]


server = pytest.mark.xdist_group("trino")  # one container for all of them


@pytest.fixture(scope="module")
def trino(tmp_path_factory):
    if reason := trino_server.missing():
        # CI sets this, so a missing server fails there instead of hiding the tests.
        if os.environ.get("DATYVIA_REQUIRE_TRINO"):
            pytest.fail(reason)
        pytest.skip(reason)
    with trino_server.running(tmp_path_factory.mktemp("trino")) as address:
        trino_server.execute(address, *split(SETUP))
        yield address


def connect(address, user="reader", **config):
    return TrinoPlugin().connect({"catalog": "lake", **config}, {"url": f"http://{user}@{address}"})


@pytest.fixture(scope="module")
def session(trino):
    s = connect(trino, schemas="shop")
    yield s
    s.close()


@pytest.fixture(scope="module")
def assets(session):
    return {tuple(a.path): a for a in discover_all(session)}


def rows(session, asset, **request):
    return session.read(asset, ReadRequest(**request), Limits()).rows


@server
def test_conformance(session, assets):
    plugin = TrinoPlugin()
    check_discovery(plugin, list(assets.values()))
    readable = [a for a in assets.values() if "read" in plugin.capabilities(a)]
    assert len(readable) == 6
    for a in readable:
        check_asset(plugin, session, a)


@server
def test_metadata(session, assets, trino):
    assert ("work",) not in assets and ("shop", "hidden") not in assets
    customer = assets["shop", "customer"]
    assert customer.schema_fields()[0] == {"name": "id", "type": "int64", "native_type": "bigint", "nullable": False,
                                           "description": "the key"}
    assert customer.facets["statistics"]["estimated_rows"] == 30 and customer.native_properties["comment"] == "people"
    assert customer.native_id.startswith("location:") and "shop" not in customer.native_id
    kinds = {f["name"]: f["type"] for f in assets["shop", "orders"].schema_fields()}
    assert kinds == {"id": "int64", "total": "decimal", "at": "timestamptz", "local": "timestamp", "day": "date",
                     "ratio": "float64", "part": "float64", "u": "uuid", "raw": "binary", "tags": "array",
                     "extra": "json", "m": "json"}
    broken = assets["shop", "broken"]
    assert broken.native_properties["problem"] == "INVALID_VIEW" and TrinoPlugin().capabilities(broken) == {}
    with pytest.raises(SourceError, match="nope"):
        connect(trino, schemas="shop,nope").discover(None)


@server
def test_lineage_keeps_every_step(session):
    pairs = {(p.upstream[1], p.downstream[1]) for p in session.extract_lineage()}
    # Also through a view named like a table, and a materialized view that Trino reads like a table.
    assert pairs == {("customer", "vip"), ("vip", "vip_orders"), ("orders", "vip_orders"),
                     ("vip_orders", "vip_count"), ("vip_count", "on_count")}


@server
def test_a_view_with_unknown_sources_is_not_readable(trino, monkeypatch):
    closed = connect(trino, schemas="shop")
    monkeypatch.setattr(closed, "_references", lambda result: None)  # a gateway may hide this
    view = next(a for a in discover_all(closed) if a.name == "vip")
    assert view.native_properties["problem"] == "SOURCES_UNKNOWN" and TrinoPlugin().capabilities(view) == {}
    assert any("views cannot be read" in w for w in closed.check()["warnings"])


@server
def test_account_warning(session, trino):
    assert session.check() == {"server_version": "484", "warnings": []}
    assert "can write" in connect(trino, "owner", schemas="shop").check()["warnings"][0]
    assert trino_server.execute(trino, "SELECT count(*) FROM shop.customer") == [[30]]  # it was only asked
    assert ["datyvia_check"] not in trino_server.execute(trino, "SHOW TABLES FROM shop")


@server
def test_values_and_filters(session, assets):
    orders, customer = assets["shop", "orders"], assets["shop", "customer"]
    big = {"field": "id", "op": "eq", "value": "9007199254740993"}
    assert rows(session, orders, filter=big) == [[
        "9007199254740993", "40.0040", "2026-01-01T19:04:05.123456+00:00", "2026-01-02T03:04:05", "2026-01-02", "nan", 0.1,
        "12151fd2-7586-11e9-8f9e-2a86e4085a59", "AP8=", ["a", None], {"a": 1, "b": {"c": "2026-01-02T03:04:05"}},
        {"k": "9007199254740993"}]]
    for field, value in (("total", "40.004"), ("at", "2026-01-02T03:04:05.123456+08:00"), ("local", "2026-01-02 03:04:05"),
                         ("day", "2026-01-02"), ("part", 0.1), ("u", "12151FD2-7586-11E9-8F9E-2A86E4085A59")):
        found = rows(session, orders, fields=["id"], filter={"field": field, "op": "eq", "value": value})
        assert found == [["9007199254740993"]], field
    # Rounded to the column's four digits, this would match.
    assert rows(session, orders, filter={"field": "total", "op": "eq", "value": "40.00401"}) == []
    assert len(rows(session, customer, filter=[{"field": "vip", "op": "eq", "value": True}, {"field": "id", "op": "lte", "value": 10}])) == 5
    assert len(rows(session, customer, filter={"field": "id", "op": "in", "value": [1, "2", 99]})) == 2
    assert len(rows(session, customer, filter={"field": "note", "op": "is_null"})) == 30
    assert rows(session, customer, filter={"field": "note", "op": "is_null", "value": False}) == []
    assert rows(session, customer, filter={"field": "name", "op": "eq", "value": "' OR 1=1 --"}) == []
    empty_last = rows(session, orders, fields=["day"], sort=[{"field": "day", "direction": "desc"}], limit=2)
    assert empty_last == [["2026-01-02"], [None]]


@server
def test_pages_come_from_one_snapshot(session, assets, trino):
    customer = assets["shop", "customer"]
    request = {"fields": ["vip", "name"], "sort": [{"field": "vip"}], "limit": 8}  # many rows share a value
    page, seen = session.read(customer, ReadRequest(**request), Limits()), []
    try:
        while True:
            seen += page.rows
            if not page.next_cursor:
                break
            trino_server.execute(trino, "INSERT INTO shop.customer VALUES (0, 'aa', false, NULL)")
            page = session.read(customer, ReadRequest(**request, cursor=page.next_cursor), Limits())
        assert len(seen) == 30 and len({r[1] for r in seen}) == 30 and "aa" not in {r[1] for r in seen}
    finally:
        trino_server.execute(trino, "DELETE FROM shop.customer WHERE id = 0")
    # Without an order, or with fields that have none, the caller is told that this is not everything.
    for more in ({}, {"sort": [{"field": "id"}]}):
        page = session.read(assets["shop", "orders"], ReadRequest(limit=2, **more), Limits())
        assert page.truncated and page.next_cursor is None and "paging" in page.notes


@server
def test_sample_and_profile(session, assets):
    assert len(session.sample(assets["shop", "customer"], SampleRequest(limit=5), Limits()).rows) == 5
    p = session.profile(assets["shop", "customer"], ProfileRequest(), Limits())
    by = {r[0]: r[1:] for r in p.rows}
    assert by["id"] == [0, 30, "1", "30"] and by["note"] == [30, 0, None, None] and by["vip"] == [0, None, None, None]
    assert p.notes == {"rows_profiled": 30, "exact": True}
    by = {r[0]: r[1:] for r in session.profile(assets["shop", "orders"], ProfileRequest(), Limits()).rows}
    assert by["at"] == [20, 1, "2026-01-01T19:04:05.123456+00:00", "2026-01-01T19:04:05.123456+00:00"]


@server
def test_another_connector_has_no_pages(trino):
    s = connect(trino, catalog="other")
    found = discover_all(s)
    odd = next(a for a in found if a.path == ["odd'na.me", "we\"ird 's %"])
    check_asset(TrinoPlugin(), s, odd)
    assert rows(s, odd, filter={"field": "per%cent", "op": "eq", "value": "x7"}) == [[7, "x7"]]
    t = next(a for a in found if a.name == "t")
    assert t.native_id is None and TrinoPlugin().capabilities(t)["read"].pagination is False
    check_asset(TrinoPlugin(), s, t, page_size=2)
    assert s.read(t, ReadRequest(limit=2, sort=[{"field": "a"}]), Limits()).truncated


@server
def test_native_query(session):
    run = lambda q, **kw: session.native_query(NativeQueryRequest(query=q, **kw), Limits())
    page = run("-- why\n SELECT count(*) AS n, 'a%b' AS t FROM shop.orders;")
    assert page.rows == [["21", "a%b"]] and [f.type for f in page.fields] == ["int64", "string"]
    page = run("(SELECT * FROM UNNEST(sequence(1, 10000)))", limit=3)
    assert len(page.rows) == 3 and page.truncated
    assert run("WITH a AS (SELECT 1 AS x) SELECT x FROM a").rows == run("VALUES 1").rows == [[1]]


@server
@pytest.mark.parametrize("query", [
    "DELETE FROM shop.customer", "/* SELECT */ DELETE FROM shop.customer", "-- SELECT\nDROP TABLE shop.customer",
    "SELECT 1; DELETE FROM shop.customer", "INSERT INTO shop.customer SELECT * FROM shop.customer",
    "CREATE TABLE shop.copy AS SELECT 1 AS x", "CALL lake.system.unregister_table('shop', 'customer')",
    "EXPLAIN ANALYZE DELETE FROM shop.customer", "EXECUTE IMMEDIATE 'DELETE FROM shop.customer'", "COMMIT",
    "SELECT * FROM (DELETE FROM shop.customer)", "WITH a AS (SELECT 1) DELETE FROM shop.customer",
    "/* /* */ DELETE FROM shop.customer", "SELECT FROM WHERE", "SELECT * FROM shop.nope", ""])
def test_native_query_cannot_write(trino, query):
    """Uses an account that could write, so only the plug-in stands in the way."""
    owner = connect(trino, "owner")
    with pytest.raises(InvalidRequest):
        owner.native_query(NativeQueryRequest(query=query or " "), Limits())
    assert owner.native_query(NativeQueryRequest(query="SELECT count(*) FROM shop.customer"), Limits()).rows == [["30"]]


@server
def test_a_slow_query_is_stopped_in_trino_too(session, trino):
    slow = "SELECT count(*) AS slowly FROM UNNEST(sequence(1, 10000)) a(x), UNNEST(sequence(1, 10000)) b(y), UNNEST(sequence(1, 10000)) c(z) WHERE x + y = z"
    with pytest.raises(SourceTimeout):
        session.native_query(NativeQueryRequest(query=slow), Limits(timeout_seconds=1))
    states = trino_server.execute(trino, "SELECT state FROM system.runtime.queries WHERE query LIKE 'SELECT count(*) AS slowly%'")
    assert states and states[0][0] in ("FAILED", "FINISHED", "FINISHING")


@server
def test_end_to_end(trino, tmp_path, monkeypatch):
    """Rename, protection through views, and replacement, over HTTP."""
    trino_server.execute(trino, "CREATE TABLE work.pay (id bigint, amount bigint)", "INSERT INTO work.pay VALUES (1, 10), (2, 20)",
                         "CREATE VIEW work.a AS SELECT * FROM work.pay", "CREATE VIEW work.b AS SELECT amount FROM work.a")
    monkeypatch.setenv("LAKE", f"http://reader@{trino}")
    w = World(tmp_path, {"trino": TrinoPlugin()})
    try:
        source = {"name": "lake", "plugin": "trino", "secrets": {"url": "env:LAKE"}, "config": {"catalog": "lake", "schemas": "work"}}
        w.call("POST", "/sources", status=400, json={**source, "config": {}})
        sid = w.call("POST", "/sources", status=201, json=source)["source_id"]
        scan = lambda: w.call("POST", f"/sources/{sid}/scan")
        assert w.call("POST", f"/sources/{sid}/check")["warnings"] == [] and scan()["assets"] == 4
        assert scan().keys() == {"assets"}  # no false changes
        pay, a, b = (w.id("work", n, source="lake") for n in ("pay", "a", "b"))
        pid, token = w.principal("agent")
        w.grant(pid, "READ", sid)
        read = lambda asset, status=200, **body: w.call("POST", f"/assets/{asset}/read", token, status, json=body)
        page = read(pay, sort=[{"field": "id"}], limit=1)
        assert read(pay, sort=[{"field": "id"}], limit=1, cursor=page["next_cursor"])["rows"] == [["2", "20"]]

        # A mark on the middle view protects the one above it, and the table below stays open.
        w.call("PATCH", f"/assets/{a}/metadata", json={"sensitive": True})
        read(b, 403), read(pay)
        w.grant(pid, "READ", pay)
        w.call("PATCH", f"/assets/{pay}/metadata", json={"sensitive": True})
        assert len(read(pay)["rows"]) == 2

        trino_server.execute(trino, "ALTER TABLE work.pay RENAME TO work.salary")
        scan()
        assert w.id("work", "salary", source="lake") == pay and len(read(pay)["rows"]) == 2
        # Replaced under the same name: noticed at once, before any scan.
        trino_server.execute(trino, "DROP TABLE work.salary", "CREATE TABLE work.salary (id bigint, amount bigint)",
                             "INSERT INTO work.salary VALUES (3, 30)")
        assert read(pay, 409)["error"]["details"]["reason"] == "source_changed"
        scan()
        read(pay, 403)  # and now it waits for a person
    finally:
        w.rt.close()


# --- without a server ---


@pytest.fixture
def replies(monkeypatch):
    """Answer requests from a list, and keep what was sent."""
    answers, sent = [], []

    def handle(_, request):
        sent.append(request)
        answer = answers.pop(0) if request.method != "DELETE" else 204
        if isinstance(answer, Exception):
            raise answer
        return httpx.Response(answer) if isinstance(answer, int) else httpx.Response(200, json=answer)
    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", handle)
    return answers, sent


DONE = {"id": "q", "columns": [{"name": "x", "type": "integer", "typeSignature": {"rawType": "integer", "arguments": []}}], "data": [[1]]}
ASK = NativeQueryRequest(query="SELECT 1")


def test_sign_in_stays_with_the_configured_host(replies):
    answers, sent = replies
    answers += [503, {"id": "q", "nextUri": "https://evil.example/v1/statement/q/1?slug=a%2Fb"}, 502, DONE]
    s = TrinoPlugin().connect({"catalog": "lake"}, {"url": "https://me%40x:p%3Aw@trino.example:8443"})
    assert s.native_query(ASK, Limits()).rows == [[1]]
    assert {(r.url.host, r.url.port) for r in sent} == {("trino.example", 8443)}
    assert sent[-1].url.raw_path == b"/v1/statement/q/1?slug=a%2Fb"
    assert all(r.headers["X-Trino-User"] == "me@x" and r.headers["Authorization"].startswith("Basic ") for r in sent)


@pytest.mark.parametrize("answer,error", [
    (401, SourceDenied), (403, SourceDenied), (404, SourceError), (302, SourceError), (["x"], SourceError),
    (httpx.ConnectError("no"), SourceUnavailable), (httpx.ReadTimeout("no"), SourceTimeout),
    ({"error": {"errorName": "CLUSTER_OUT_OF_MEMORY", "errorType": "INTERNAL_ERROR", "message": "m"}}, SourceError)])
def test_failures_are_told_apart(replies, answer, error):
    replies[0].append(answer)
    s = TrinoPlugin().connect({"catalog": "lake"}, {"url": "https://me:hunter2@trino.example"})
    with pytest.raises(error) as e:
        s.native_query(ASK, Limits())
    assert "hunter2" not in str(e.value)


def test_a_busy_server_is_given_up_on_and_running_work_is_cancelled(replies):
    answers, sent = replies
    answers += [{"id": "q", "nextUri": "https://trino.example/v1/statement/q/1"}, *[503] * 50]
    s = TrinoPlugin().connect({"catalog": "lake"}, {"url": "https://me@trino.example"})
    with pytest.raises(SourceUnavailable):
        s.native_query(ASK, Limits(timeout_seconds=0.5))
    assert sent[-1].method == "DELETE" and sent[-1].url.path == "/v1/statement/q/1"


@pytest.mark.parametrize("url", ["trino.example", "https://trino.example", "ftp://me@trino.example", "http://me:pw@trino.example", "http://[", ""])
def test_unusable_addresses_are_refused(url):
    with pytest.raises(InvalidRequest) as e:
        TrinoPlugin().connect({"catalog": "lake"}, {"url": url})
    assert "pw" not in str(e.value).replace("password", "")


@pytest.mark.parametrize("config", [{}, {"catalog": ""}, {"catalog": 1}, {"catalog": "x", "schemas": " , "}])
def test_unusable_settings_are_refused(config):
    with pytest.raises(InvalidRequest):
        TrinoPlugin().validate_config(config)


@pytest.mark.parametrize("native,value", [
    ("bigint", "1 OR 1=1"), ("bigint", True), ("bigint", 1.5), ("bigint", "１"), ("decimal(3,1)", "1e999999999"), ("decimal(3,1)", "NaN"),
    ("double", "x"), ("boolean", "maybe"), ("boolean", 1), ("date", "2026-13-01"), ("timestamp(6)", "2026-01-01' OR '1"),
    ("timestamp(6)", "2026-01-01 00:00:00Z"), ("uuid", "x"), ("time(6)", "noon"), ("varbinary", "AA=="), ("array(bigint)", "1"), ("json", "1"), ("varchar", True)])
def test_filter_values_must_fit_their_field(native, value):
    with pytest.raises(InvalidRequest):
        _literal(value, "f", native)


def test_times_from_other_connectors_keep_their_digits_and_zone():
    assert _moment("2026-01-02 03:04:05.123456789012 +08:00", True) == "2026-01-02T03:04:05.123456789012+08:00"
    assert _moment("2026-07-02 03:04:05.000 Europe/Vienna", True) == "2026-07-02T03:04:05+02:00"


def test_an_incomplete_description_fails_the_scan(monkeypatch):
    s = TrinoPlugin().connect({"catalog": "lake"}, {"url": "http://me@trino.example"})
    answers = {"schemata": [["shop"]], "catalogs": [["iceberg"]], "'tables": [], "information_schema\".\"tables": [["shop", "bad", "BASE TABLE"]]}
    monkeypatch.setattr(s, "_run", lambda text, limits=None: next((v for k, v in answers.items() if k in text), []))
    with pytest.raises(SourceError, match="shop.bad"):
        s.discover(None)
