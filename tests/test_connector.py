import pathlib
import re

import pytest
from conftest import SECRET
from memory_plugin import table

import datyvia
from datyvia.core.errors import SourceError

ROWS = [[str(i), f"n{i}"] for i in range(5)]


@pytest.fixture
def agent(world):
    sid = world.source(table("s", "a", rows=ROWS))
    pid, token = world.principal("agent")
    world.grant(pid, "READ", sid)
    return token, world.id("s", "a")


def test_core_names_no_source():
    root = pathlib.Path(datyvia.__file__).parent
    for folder in ("core", "catalog", "connector", "platform", "api"):
        for file in (root / folder).rglob("*.py"):
            code = file.read_text()
            assert not re.search(r"datyvia\.plugins\.|from \.\.plugins|psycopg|httpx", code), file


def test_capabilities_cannot_exceed_manifest(world, agent):
    ops = world.call("GET", f"/assets/{agent[1]}/capabilities", agent[0])["operations"]
    assert set(ops) == {"read", "sample", "profile"}


def test_paging_and_cursor_is_bound(world, agent):
    token, a = agent
    path = f"/assets/{a}/read"
    rows, cursor = [], None
    while True:
        page = world.call("POST", path, token, json={"limit": 2, "cursor": cursor})
        rows += page["rows"]
        cursor = page["next_cursor"] or None
        if not cursor:
            break
        kept = cursor
    assert rows == ROWS
    world.call("POST", path, token, status=400, json={"limit": 3, "cursor": kept})
    world.call("POST", path, token, status=400, json={"limit": 2, "cursor": "AAAA"})
    pid, other = world.principal("other")
    world.grant(pid, "READ", a)
    world.call("POST", path, other, status=400, json={"limit": 2, "cursor": kept})


@pytest.mark.parametrize("body,status", [
    ({"fields": ["nope"]}, 400), ({"fields": []}, 400), ({"limit": 0}, 400), ({"limit": 5000}, 400),
    ({"filter": {"field": "id", "op": "gt", "value": "1"}}, 422),
    ({"filter": {"field": "id", "op": "eq", "value": None}}, 400),
    ({"sort": [{"field": "id"}]}, 422), ({"unknown": 1}, 400)])
def test_bad_requests_never_reach_the_source(world, agent, body, status):
    world.call("POST", f"/assets/{agent[1]}/read", agent[0], status=status, json=body)
    assert world.plugin.calls == 0


def test_unsupported_operation(world, agent):
    world.call("POST", f"/assets/{agent[1]}/search", agent[0], status=422, json={"mode": "keyword", "text": "x"})


def test_audit_trail(world, agent):
    token, a = agent
    world.call("POST", f"/assets/{a}/read", token, headers={"X-Datyvia-On-Behalf-Of": "maria"},
               json={"filter": {"field": "name", "op": "eq", "value": "n3-private"}})
    outcome, start = world.call("GET", "/audit?limit=2")
    assert (start["phase"], outcome["phase"]) == ("start", "outcome")
    assert start["request_id"] == outcome["request_id"]
    assert start["on_behalf_of"] == "maria" and start["target_name"] == "mem/s/a"
    assert start["detail"]["filter"] == ["name eq"] and "n3-private" not in str(start)
    _, stranger = world.principal("stranger")
    world.call("POST", f"/assets/{a}/read", stranger, status=404, json={})
    assert world.call("GET", "/audit?limit=1")[0]["phase"] == "denied"


def test_no_audit_means_no_read(world, agent, monkeypatch):
    def broken(*_, **__):
        raise RuntimeError("disk full")
    monkeypatch.setattr(world.rt.audit, "write", broken)
    with pytest.raises(RuntimeError):
        world.call("POST", f"/assets/{agent[1]}/read", agent[0], json={})
    assert world.plugin.calls == 0


@pytest.mark.parametrize("error", [SourceError(f"login failed for {SECRET}"), ValueError(f"boom {SECRET}")])
def test_secrets_stay_out_of_errors(world, agent, error):
    world.plugin.error = error
    r = world.http.post(f"/v1/assets/{agent[1]}/read", headers={"Authorization": f"Bearer {agent[0]}"}, json={})
    assert r.status_code == 502 and SECRET not in r.text
    assert SECRET not in str(world.call("GET", "/audit"))


def test_raw_secret_is_refused_and_not_echoed(world):
    r = world.http.post("/v1/sources", headers={"Authorization": f"Bearer {world.admin}"}, json={
        "name": "x", "plugin": "memory", "secrets": {"password": SECRET}})
    assert r.status_code == 400 and SECRET not in r.text
