from memory_plugin import table

ROWS = [["1", "ann"], ["2", "bob"]]


def test_no_token_and_no_grant(world):
    world.source(table("s", "a", rows=ROWS))
    assert world.http.get("/v1/assets").status_code == 401
    a = world.id("s", "a")
    _, token = world.principal("agent")
    assert world.call("GET", "/assets", token) == {"total": 0, "assets": []}
    assert world.call("GET", "/sources", token) == []
    assert world.call("GET", "/changes", token)["changes"] == []
    for path in ("", "/children", "/history", "/capabilities", "/lineage"):
        world.call("GET", f"/assets/{a}{path}", token, status=404)
    world.call("POST", f"/assets/{a}/read", token, status=404, json={})
    world.call("POST", "/resolve", token, status=404, json={"source": "mem", "path": ["s", "a"]})
    assert world.plugin.calls == 0


def test_browse_does_not_allow_read(world):
    sid = world.source(table("s", "a", rows=ROWS))
    pid, token = world.principal("agent")
    world.grant(pid, "BROWSE", sid)
    a = world.id("s", "a")
    world.call("GET", f"/assets/{a}", token)
    world.call("POST", f"/assets/{a}/read", token, status=403, json={})
    world.call("PATCH", f"/assets/{a}/metadata", token, status=403, json={"owner": "me"})
    assert world.plugin.calls == 0


def test_inherited_read_and_revoke(world):
    sid = world.source(table("s", "a", rows=ROWS))
    pid, token = world.principal("agent")
    gid = world.grant(pid, "READ", sid)["grant_id"]
    a = world.id("s", "a")
    assert world.call("POST", f"/assets/{a}/read", token, json={})["rows"] == ROWS
    world.call("DELETE", f"/grants/{gid}", status=204)
    world.call("POST", f"/assets/{a}/read", token, status=404, json={})


def test_group_grant(world):
    sid = world.source(table("s", "a", rows=ROWS))
    group, none = world.principal("team", "group")
    member, token = world.principal("agent")
    assert none is None
    world.call("POST", f"/principals/{group}/members", status=204, json={"member_id": member})
    world.grant(group, "READ", sid)
    world.call("POST", f"/assets/{world.id('s', 'a')}/read", token, json={})


def test_admin_also_needs_read_grant(world):
    world.source(table("s", "a", rows=ROWS))
    world.call("POST", f"/assets/{world.id('s', 'a')}/read", status=403, json={})


def test_sensitive_needs_direct_grant(world):
    sid = world.source(table("s", "a", rows=ROWS), table("s", "v", rows=ROWS), table("s", "w", rows=ROWS))
    world.plugin.lineage = [(["s", "a"], ["s", "v"])]
    world.call("POST", f"/sources/{sid}/scan")
    a, v, w = (world.id("s", n) for n in "avw")
    pid, token = world.principal("agent")
    world.grant(pid, "READ", sid)
    world.call("PATCH", f"/assets/{a}/metadata", json={"sensitive_fields": ["name"]})
    world.call("POST", f"/assets/{a}/read", token, status=403, json={})
    world.call("POST", f"/assets/{v}/read", token, status=403, json={})  # a view over it
    world.call("POST", f"/assets/{w}/read", token, json={})
    world.grant(pid, "READ", a)
    world.call("POST", f"/assets/{a}/read", token, json={})


def test_sensitive_container_covers_children(world):
    sid = world.source(table("s", "a", rows=ROWS))
    pid, token = world.principal("agent")
    world.grant(pid, "READ", sid)
    world.call("PATCH", f"/assets/{world.id('s')}/metadata", json={"sensitive": True})
    world.call("POST", f"/assets/{world.id('s', 'a')}/read", token, status=403, json={})


def test_native_query_grant_only_on_source(world):
    world.source(table("s", "a"))
    pid, _ = world.principal("agent")
    world.grant(pid, "NATIVE_QUERY", world.id("s", "a"), status=400)


def test_only_admin_routes(world):
    sid = world.source(table("s", "a"))
    pid, token = world.principal("agent")
    world.grant(pid, "MANAGE", sid)
    world.call("GET", "/audit", token, status=403)
    world.call("POST", "/principals", token, status=403, json={"name": "x"})
    world.call("DELETE", f"/sources/{sid}", token, status=403)
    world.call("POST", "/sources", token, status=403, json={
        "name": "x", "plugin": "memory", "secrets": {"password": "env:MEM_PASSWORD"}})


def test_reported_lineage(world):
    sid = world.source(table("s", "a"), table("s", "b"))
    event = {"eventType": "COMPLETE", "job": {"namespace": "etl", "name": "nightly"},
             "inputs": [{"namespace": "mem", "name": "s.a"}, {"namespace": "crm", "name": "leads"}],
             "outputs": [{"namespace": "mem", "name": "db.s.b"}]}
    pid, token = world.principal("pipeline")
    world.call("POST", "/lineage", token, status=404, json=event)
    world.grant(pid, "BROWSE", sid)
    world.call("POST", "/lineage", token, status=403, json=event)
    world.grant(pid, "MANAGE", world.id("s", "b"))
    assert world.call("POST", "/lineage", token, json=event) == {"recorded": 2, "unmatched": ["ext:crm/leads"]}
    graph = world.call("GET", f"/assets/{world.id('s', 'b')}/lineage")
    assert sorted(n["name"] for n in graph["nodes"]) == ["a", "b", "crm/leads"]
    # Someone who can only see b must not learn that a exists.
    other, token2 = world.principal("other")
    world.grant(other, "BROWSE", world.id("s", "b"))
    graph = world.call("GET", f"/assets/{world.id('s', 'b')}/lineage", token2)
    assert "a" not in [n["name"] for n in graph["nodes"]]
    world.call("POST", "/lineage", status=400, json={"job": {}})
