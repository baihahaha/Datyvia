"""An outside consumer keeps references, reads through them and notices changes."""

import json
import sys
from collections import namedtuple
from pathlib import Path

import httpx
import psycopg
import pytest
from conftest import World
from test_astra import DOCS, ROWS, session
from test_lifecycle import rescan, t

from datyvia.plugins.astra import AstraPlugin
from datyvia.plugins.postgres import PostgresPlugin

sys.path.insert(0, str(Path(__file__).parents[1] / "examples"))
from ontology_provider import Datyvia, DatyviaProvider, reference, review  # noqa: E402

Where = namedtuple("Where", "column op value")


class Unavailable(Exception):
    pass


def client(w, token):
    w.http.headers["Authorization"] = f"Bearer {token}"
    return Datyvia(w.http)


# --- expected versions ---


@pytest.fixture
def ctx(world):
    sid = world.source(t())
    pid, token = world.principal("ontology")
    a = world.id("s", "a")
    world.grant(pid, "READ", a)
    return world, sid, a, token


@pytest.mark.parametrize("op,extra", [("read", {}), ("sample", {})])
@pytest.mark.parametrize("change,current", [
    (dict(native="2"), {"generation": 2, "schema_version": 1}),
    (dict(fields=("id", "name", "extra")), {"generation": 1, "schema_version": 2})])
def test_expected_version(ctx, op, extra, change, current):
    w, sid, a, token = ctx
    pin = {"expected_generation": 1, "expected_schema_version": 1}
    page = w.call("POST", f"/assets/{a}/{op}", token, json=pin)
    assert page["asset_version"] == {"generation": 1, "schema_version": 1}
    rescan(w, sid, t(**change))
    calls = w.plugin.calls
    e = w.call("POST", f"/assets/{a}/{op}", token, status=409, json=pin)["error"]
    assert e["code"] == "STALE_METADATA" and e["details"] == {"reason": "version_changed", **current}
    assert w.plugin.calls == calls  # the source was never contacted
    assert w.call("POST", f"/assets/{a}/{op}", token, json={})["asset_version"] == current  # still optional
    w.call("POST", f"/assets/{a}/{op}", token, json={f"expected_{k}": v for k, v in current.items()})
    entry = next(e for e in w.call("GET", "/audit?limit=9") if e["phase"] == "start")
    assert {k: entry["detail"][k] for k in current} == current


def test_version_is_not_revealed_without_permission(ctx):
    w, sid, a, _ = ctx
    pid, token = w.principal("browser")
    w.call("POST", f"/assets/{a}/read", token, status=404, json={"expected_generation": 9})
    w.grant(pid, "BROWSE", a)
    e = w.call("POST", f"/assets/{a}/read", token, status=403, json={"expected_generation": 9})["error"]
    assert e["details"] is None


def test_comment_does_not_end_a_reference(ctx):
    w, sid, a, token = ctx
    noted = t()
    noted.facets["schema"]["fields"][0]["description"] = "the customer number"
    assert rescan(w, sid, noted) == []
    assert w.call("GET", f"/assets/{a}")["facets"]["schema"]["fields"][0]["description"] == "the customer number"


# --- references ---


@pytest.mark.parametrize("change,status,word", [
    ({}, "same", None), (dict(fields=("id", "name", "extra")), "compatible", None),
    (dict(fields=("id",)), "incompatible", "gone"), (dict(native="2"), "incompatible", "replaced"),
    (None, "missing", "no longer")])
def test_review_of_a_saved_reference(ctx, change, status, word):
    w, sid, a, token = ctx
    api = client(w, token)
    saved = json.loads(json.dumps(reference(api, "mem", ["s", "a"])))
    rescan(w, sid, *([] if change is None else [t(**change)]))
    result = review(api, saved, ["name"])
    assert result["status"] == status and (word is None or word in result["problems"][0])
    if status == "compatible":
        assert DatyviaProvider(api, {"a": result["current"]}).fetch("a", ["name"])


def test_retyped_field_needs_a_person(ctx):
    w, sid, a, token = ctx
    api = client(w, token)
    saved = reference(api, "mem", ["s", "a"])
    other = t()
    other.facets["schema"]["fields"][1]["native_type"] = "number"
    rescan(w, sid, other)
    assert "from s to number" in review(api, saved, ["name"])["problems"][0]
    assert review(api, saved, ["id"])["status"] == "compatible"  # not a field it uses


def _keyed(nullable=False, keys=("id",), links=("other",), unique=(("id", "name"),)):
    a = t()
    a.facets["schema"]["fields"][0]["nullable"] = nullable
    a.facets["constraints"] = {"primary_key": list(keys), "unique": [list(u) for u in unique], "foreign_keys": [
        {"fields": ["name"], "references": {"path": ["s", target], "fields": ["id"]}} for target in links]}
    return a


@pytest.mark.parametrize("change,used,word", [
    (dict(nullable=True), ["id"], "can now be empty"), (dict(nullable=True), ["name"], None),
    (dict(keys=()), ["name"], "primary key"), (dict(keys=("id", "name")), ["id"], "primary key"),
    (dict(links=()), ["name"], "links"), (dict(links=("elsewhere",)), ["name"], "links"),
    (dict(unique=()), ["name"], "unique"), (dict(unique=(("name", "id"), ("name",))), ["name"], None),
    (dict(links=()), ["id"], None), (dict(nullable=True), ["nope"], "was not there")])
def test_review_covers_keys_and_empty_values(world, change, used, word):
    sid = world.source(_keyed())
    api = client(world, world.admin)
    saved = reference(api, "mem", ["s", "a"])
    rescan(world, sid, _keyed(**change))
    result = review(api, saved, used)
    assert result["current"]["schema_version"] == 2
    assert result["status"] == ("incompatible" if word else "compatible")
    assert word is None or any(word in p for p in result["problems"])
    unknown = review(api, {**saved, "schema_version": 9}, used)
    assert unknown["status"] == "incompatible" and "not known" in unknown["problems"][0]


def test_literal_dot_is_not_a_path(world):
    """Field names are used as they are, so `a.b` is one field."""
    sid = world.source(t(fields=("a.b", "a"), rows=(("dotted", "plain"),)))
    pid, token = world.principal("x")
    world.grant(pid, "READ", sid)
    api = client(world, token)
    p = DatyviaProvider(api, {"a": reference(api, "mem", ["s", "a"])})
    assert p.fetch("a", ["a.b"]) == [{"a.b": "dotted"}]


# --- one business object from two sources ---


@pytest.fixture
def two_sources(pg_dsn, tmp_path, monkeypatch):
    """Customers in Postgres, their orders in Astra DB."""
    monkeypatch.setenv("T_DSN", pg_dsn)
    monkeypatch.setenv("T_URL", "https://x")
    monkeypatch.setenv("T_TOKEN", "t")
    astra = AstraPlugin()
    monkeypatch.setattr(astra, "connect", lambda config, secrets: session())
    with psycopg.connect(pg_dsn, autocommit=True) as db:
        db.execute("""DROP SCHEMA IF EXISTS trial CASCADE; CREATE SCHEMA trial; SET search_path TO trial;
            CREATE TABLE customer (id bigint PRIMARY KEY, name text NOT NULL, score int, since date);
            CREATE TABLE account (no text PRIMARY KEY, owner bigint REFERENCES customer);
            CREATE TABLE log (line int);
            INSERT INTO customer SELECT g, 'c' || g, nullif(g % 4, 0), '2026-01-01' FROM generate_series(0, 2499) g;
            INSERT INTO log SELECT generate_series(1, 1500)""")
        w = World(tmp_path, {"postgres": PostgresPlugin(), "astra": astra})
        pid, token = w.principal("ontology")
        for name, plugin, secrets in (("crm", "postgres", {"dsn": "env:T_DSN"}),
                                      ("lake", "astra", {"endpoint": "env:T_URL", "token": "env:T_TOKEN"})):
            sid = w.call("POST", "/sources", status=201, json={"name": name, "plugin": plugin, "secrets": secrets})["source_id"]
            w.call("POST", f"/sources/{sid}/scan")
            w.grant(pid, "READ", sid)
        api = client(w, token)
        crm = DatyviaProvider(api, {f"trial.{n}": reference(api, "crm", ["trial", n])
                                    for n in ("customer", "account", "log")}, Unavailable)
        lake = DatyviaProvider(api, {"b.rows": reference(api, "lake", ["b", "rows"]),
                                     "a.docs": reference(api, "lake", ["a", "docs"])}, Unavailable)
        yield w, db, crm, lake
        w.rt.close()


def test_provider_metadata(two_sources):
    _, _, crm, lake = two_sources
    customer, account = crm.asset("trial.customer"), crm.asset("trial.account")
    assert [(c.name, c.nullable, c.primary_key) for c in customer.columns][:2] == [("id", False, True), ("name", False, False)]
    assert "INT" in customer.column("id").type
    assert account.foreign_keys == [("owner", "trial.customer", "id")]
    assert crm.profile("trial.customer")["score"] == {"distinct": 3, "nulls": 625}
    with pytest.raises(Unavailable, match="UNSUPPORTED_CAPABILITY"):
        lake.profile("b.rows")


def test_provider_reads(two_sources):
    _, _, crm, lake = two_sources
    c, cols = "trial.customer", ["id", "score"]
    assert len(crm.fetch(c, cols)) == 2500  # several pages
    assert len(crm.fetch(c, cols, [Where("id", "in", list(range(250)))])) == 250  # several requests
    assert crm.fetch(c, cols, [Where("id", "in", [])]) == []
    assert [r["id"] for r in crm.fetch(c, ["id"], [Where("id", "ge", 10), Where("id", "lt", 20)], [("id", True)], 3, 2)] == [17, 16, 15]
    kept = crm.fetch(c, cols, [Where("score", "not-in", [1, 2]), Where("id", "lt", 8)])
    assert [r["id"] for r in kept] == [3, 7]  # empty values are left out
    for down in (True, False):  # empty values last, both ways
        page = crm.fetch(c, cols, [Where("id", "lt", 8)], [("score", down)])
        assert [r["score"] for r in page][-2:] == [None, None]
    with pytest.raises(Unavailable, match="more rows"):
        crm.fetch("trial.log", ["line"])  # never a silently shortened answer


def test_provider_does_what_the_source_cannot(two_sources, monkeypatch):
    """Astra DB cannot sort or exclude values."""
    _, _, _, lake = two_sources
    assert lake.fetch("b.rows", ["big"], order_by=[("id", True)], limit=2, offset=1) == [{"big": 2**60 + 9}, {"big": 2**60 + 8}]
    left = lake.fetch("b.rows", ["id"], [Where("id", "not-in", [0, 1])], [("id", False)])
    assert [r["id"] for r in left] == list(range(2, 11))
    monkeypatch.setattr("ontology_provider.LOCAL_ROWS", 5)
    with pytest.raises(Unavailable, match="more than 5 rows"):
        lake.fetch("b.rows", ["id"], order_by=[("id", False)])


def test_object_from_two_sources(two_sources):
    w, db, crm, lake = two_sources
    orders = lake.fetch("b.rows", ["id", "price"])
    assert len(orders) == len(ROWS)
    people = crm.fetch("trial.customer", ["id", "name"], [Where("id", "in", [o["id"] for o in orders])])
    assert {p["name"] for p in people} == {f"c{r['id']}" for r in ROWS}
    assert len(lake.fetch("a.docs", ["_id"])) == len(DOCS)  # documents, which declare no schema

    db.execute("ALTER TABLE trial.customer RENAME COLUMN name TO full_name")
    with pytest.raises(Unavailable, match="STALE_METADATA"):  # noticed before a scan
        crm.fetch("trial.customer", ["name"], limit=1)
    sid = next(s["id"] for s in w.call("GET", "/sources") if s["name"] == "crm")
    w.call("POST", f"/sources/{sid}/scan")
    with pytest.raises(Unavailable, match="has changed"):  # and refused after it, even for other fields
        crm.fetch("trial.customer", ["id"], limit=1)
