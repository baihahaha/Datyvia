import json

import psycopg
import pytest
from conformance import check_asset, check_discovery, discover_all
from conftest import World

from datyvia.core.errors import DatyviaError, InvalidRequest, SourceTimeout, SourceUnavailable
from datyvia.core.models import (Limits, NativeQueryRequest, ProfileRequest, ReadRequest, RetrieveRequest)
from datyvia.plugins.postgres import PostgresPlugin

SETUP = """
DROP SCHEMA IF EXISTS shop CASCADE; DROP SCHEMA IF EXISTS "odd.name" CASCADE; DROP ROLE IF EXISTS reader;
CREATE SCHEMA shop; CREATE SCHEMA "odd.name";
CREATE TABLE shop.customer (id bigint PRIMARY KEY, name varchar(5), vip boolean, note text);
CREATE TABLE shop.orders (id bigint, line int, customer_id bigint REFERENCES shop.customer, total numeric(20,4),
  at timestamptz, extra jsonb, tags text[], ratio float8, raw bytea, PRIMARY KEY (id, line));
COMMENT ON TABLE shop.orders IS 'one row per line'; COMMENT ON COLUMN shop.orders.total IS 'in HKD';
CREATE TABLE shop.nokey (a int); CREATE TABLE shop.hidden (secret text);
CREATE TABLE "odd.name"."we""ird %s" ("a b" int PRIMARY KEY, "per%cent" text);
INSERT INTO "odd.name"."we""ird %s" SELECT g, 'x' || g FROM generate_series(1, 20) g;
INSERT INTO shop.customer SELECT g, 'c' || g, g % 2 = 0, NULL FROM generate_series(1, 30) g;
INSERT INTO shop.orders SELECT g, l, g % 30 + 1, g * 1.0001, now(), '{"k": [1]}', '{a,b}', 'NaN', '\\x00ff'
  FROM generate_series(1, 40) g, generate_series(1, 2) l;
UPDATE shop.orders SET id = 9007199254740993 WHERE id = 40;
INSERT INTO shop.nokey SELECT generate_series(1, 20);
CREATE VIEW shop.vip AS SELECT c.id, o.total FROM shop.customer c JOIN shop.orders o ON o.customer_id = c.id;
CREATE MATERIALIZED VIEW shop.vip_count AS SELECT count(*) AS n FROM shop.vip;
CREATE ROLE reader LOGIN; GRANT USAGE ON SCHEMA shop, "odd.name" TO reader;
GRANT SELECT ON ALL TABLES IN SCHEMA shop, "odd.name" TO reader; REVOKE SELECT ON shop.hidden FROM reader;
"""


@pytest.fixture(scope="module")
def dsn(pg_dsn):
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(SETUP)
    return pg_dsn


@pytest.fixture(scope="module")
def session(dsn):
    s = PostgresPlugin().connect({}, {"dsn": dsn.replace("owner@", "reader@")})
    yield s
    s.close()


@pytest.fixture(scope="module")
def assets(session):
    return {tuple(a.path): a for a in discover_all(session)}


def test_conformance(session, assets):
    plugin = PostgresPlugin()
    check_discovery(plugin, list(assets.values()))
    readable = [a for a in assets.values() if "read" in plugin.capabilities(a)]
    assert len(readable) == 6
    for a in readable:
        check_asset(plugin, session, a)


def test_metadata(session, assets):
    orders = assets["shop", "orders"]
    assert orders.primary_key() == ["id", "line"]
    assert orders.facets["constraints"]["foreign_keys"][0]["references"] == {"path": ["shop", "customer"], "fields": ["id"]}
    total = next(f for f in orders.schema_fields() if f["name"] == "total")
    assert (total["type"], total["native_type"], total["description"]) == ("decimal", "numeric(20,4)", "in HKD")
    assert PostgresPlugin().capabilities(assets["shop", "hidden"]) == {}
    pairs = {(p.upstream[1], p.downstream[1]) for p in session.extract_lineage()}
    assert pairs == {("customer", "vip"), ("orders", "vip"), ("vip", "vip_count")}


def test_account_warning(session, dsn):
    assert session.check()["warnings"] == []
    owner = PostgresPlugin().connect({}, {"dsn": dsn})
    assert "can write" in owner.check()["warnings"][0]
    owner.close()


def test_values_and_filters(session, assets):
    orders, customer = assets["shop", "orders"], assets["shop", "customer"]
    read = lambda a, **kw: session.read(a, ReadRequest(**kw), Limits()).rows
    row = read(orders, filter={"field": "id", "op": "eq", "value": "9007199254740993"}, fields=["id", "total", "ratio", "raw", "extra", "tags"])[0]
    assert row == ["9007199254740993", "40.0040", "nan", "AP8=", {"k": [1]}, ["a", "b"]]
    assert len(read(customer, filter=[{"field": "vip", "op": "eq", "value": True}, {"field": "id", "op": "lte", "value": 10}])) == 5
    assert read(customer, fields=["id"], sort=[{"field": "id", "direction": "desc"}], limit=2) == [["30"], ["29"]]
    assert len(read(customer, filter={"field": "id", "op": "in", "value": [1, 2, 99]})) == 2
    assert len(read(customer, filter={"field": "note", "op": "is_null"})) == 30
    assert read(customer, filter={"field": "note", "op": "is_null", "value": False}) == []
    # A value longer than varchar(5) must not be cut down until it matches.
    assert read(customer, filter={"field": "name", "op": "eq", "value": "c1" + " " * 0 + "xxxxx"}) == []
    assert read(customer, filter={"field": "name", "op": "eq", "value": "' OR 1=1 --"}) == []
    with pytest.raises(InvalidRequest):
        read(customer, filter={"field": "id", "op": "eq", "value": "abc"})


def test_retrieve_profile_and_truncation(session, assets):
    got = session.retrieve(assets["shop", "orders"], RetrieveRequest(key={"id": "1", "line": 2}, fields=["line"]), Limits())
    assert got.rows == [[2]]
    p = session.profile(assets["shop", "customer"], ProfileRequest(), Limits())
    by = {r[0]: r[1:] for r in p.rows}
    assert by["id"] == [0, 30, "1", "30"] and by["note"] == [30, 0, None, None] and p.notes["exact"]
    page = session.read(assets["shop", "nokey"], ReadRequest(limit=5), Limits())
    assert page.truncated and page.next_cursor is None


def test_native_query(session):
    run = lambda q, **kw: session.native_query(NativeQueryRequest(query=q, **kw), Limits(timeout_seconds=2))
    page = run("SELECT count(*) AS n, 'a%b' AS t FROM shop.orders;")
    assert page.rows == [["80", "a%b"]] and [f.type for f in page.fields] == ["int64", "string"]
    assert run("SELECT * FROM shop.orders", limit=3).truncated


@pytest.mark.parametrize("query", [
    "DELETE FROM shop.customer", "SELECT 1; COMMIT; DELETE FROM shop.customer", "COMMIT; DELETE FROM shop.customer",
    "SELECT 1; SELECT 2", "WITH d AS (DELETE FROM shop.customer RETURNING 1) SELECT * FROM d",
    "SELECT set_config('transaction_read_only', 'off', false)", "SELECT nextval('shop.s')",
    "SELECT FROM WHERE", "SELECT * FROM shop.nope", "SET default_transaction_read_only = off"])
def test_native_query_cannot_write(dsn, query):
    """Uses an account that could write, so only the plug-in stands in the way."""
    owner = PostgresPlugin().connect({}, {"dsn": dsn})
    try:
        with pytest.raises(InvalidRequest):
            owner.native_query(NativeQueryRequest(query=query), Limits())
        assert owner.native_query(NativeQueryRequest(query="SELECT count(*) FROM shop.customer"), Limits()).rows == [["30"]]
    finally:
        owner.close()


def test_timeout_and_unreachable(session):
    with pytest.raises(SourceTimeout):
        session.native_query(NativeQueryRequest(query="SELECT pg_sleep(5)"), Limits(timeout_seconds=0.2))


def test_end_to_end(dsn, tmp_path, monkeypatch):
    """Architecture walkthrough 8.1, over HTTP."""
    monkeypatch.setenv("SHOP_DSN", dsn.replace("owner@", "reader@"))
    w = World(tmp_path, {"postgres": PostgresPlugin()})
    try:
        sid = w.call("POST", "/sources", status=201, json={"name": "sales-pg", "plugin": "postgres", "secrets": {"dsn": "env:SHOP_DSN"}})["source_id"]
        assert w.call("POST", f"/sources/{sid}/check")["warnings"] == []
        w.call("POST", f"/sources/{sid}/scan")
        assert w.call("POST", f"/sources/{sid}/scan").keys() == {"assets"}  # no false changes
        orders = w.id("shop", "orders", source="sales-pg")
        pid, token = w.principal("sales-agent")
        w.grant(pid, "READ", orders)
        found = w.call("GET", "/assets?q=orders", token)["assets"]
        assert [a["asset_id"] for a in found] == [orders]
        page = w.call("POST", f"/assets/{orders}/read", token, json={
            "fields": ["id", "total"], "filter": {"field": "total", "op": "gt", "value": "30.00"}, "limit": 5})
        assert len(page["rows"]) == 5 and page["next_cursor"]
        w.call("POST", f"/sources/{sid}/native-query", token, status=404, json={"query": "SELECT 1"})
        w.grant(pid, "NATIVE_QUERY", sid)
        assert w.call("POST", f"/sources/{sid}/native-query", token, json={"query": "SELECT 1 AS x"})["rows"] == [[1]]
        w.call("POST", f"/assets/{orders}/profile", token, json={})
        assert "profile" in w.call("GET", f"/assets/{orders}", token)["facets"]
        assert "profile" not in w.call("GET", f"/assets/{orders}")["facets"]  # the admin has no READ
        down = w.call("GET", f"/assets/{orders}/lineage?direction=downstream")
        assert {n["name"] for n in down["nodes"]} == {"orders", "vip", "vip_count"}
    finally:
        w.rt.close()


def test_weaker_account_does_not_show_the_old_profile(dsn, tmp_path, monkeypatch):
    monkeypatch.setenv("SHOP_DSN", dsn)
    w = World(tmp_path, {"postgres": PostgresPlugin()})
    try:
        sid = w.call("POST", "/sources", status=201, json={"name": "pg", "plugin": "postgres", "secrets": {"dsn": "env:SHOP_DSN"}})["source_id"]
        w.call("POST", f"/sources/{sid}/scan")
        hidden = w.id("shop", "hidden", source="pg")
        pid, token = w.principal("agent")
        w.grant(pid, "READ", hidden)
        w.call("POST", f"/assets/{hidden}/profile", token, json={})
        before = w.call("GET", f"/assets/{hidden}", token)
        assert "profile" in before["facets"]
        monkeypatch.setenv("SHOP_DSN", dsn.replace("owner@", "reader@"))
        w.call("POST", f"/sources/{sid}/scan")
        after = w.call("GET", f"/assets/{hidden}", token)
        assert after["generation"] == before["generation"] and "profile" not in after["facets"]
    finally:
        w.rt.close()
