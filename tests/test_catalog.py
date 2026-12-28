from memory_plugin import table


def scan(world, sid, *assets, status=200):
    from datyvia.core.models import AssetDescriptor
    world.plugin.assets = [AssetDescriptor(kind="container", path=["s"]), *assets]
    position = world.call("GET", "/changes?limit=1000")["position"]
    world.call("POST", f"/sources/{sid}/scan", status=status)
    return world.events(position)


def test_repeat_scan_changes_nothing(world):
    sid = world.source(table("s", "a"))
    assert scan(world, sid, table("s", "a")) == []


def test_rename_keeps_id(world):
    sid = world.source(table("s", "a", native_id="1"))
    old = world.id("s", "a")
    assert scan(world, sid, table("s", "b", native_id="1")) == ["renamed"]
    assert world.id("s", "b") == old


def test_rebuilt_table_keeps_id_and_reports_it(world):
    sid = world.source(table("s", "a", native_id="1"))
    old = world.id("s", "a")
    # The usual swap: the old table is kept as a backup under a new name.
    events = scan(world, sid, table("s", "a", native_id="2"), table("s", "a_old", native_id="1"))
    assert sorted(events) == ["created", "recreated"]
    assert world.id("s", "a") == old


def test_missing_then_restored_keeps_curation(world):
    sid = world.source(table("s", "a"), table("s", "b"))
    a = world.id("s", "a")
    world.call("PATCH", f"/assets/{a}/metadata", json={"description": "kept"})
    assert scan(world, sid, table("s", "b")) == ["missing"]
    assert world.call("GET", "/assets?kind=table")["total"] == 1
    assert scan(world, sid, table("s", "a"), table("s", "b")) == ["restored", "recreated"]
    assert world.call("GET", f"/assets/{a}")["description"] == "kept"


def test_failed_scan_removes_nothing(world):
    sid = world.source(table("s", "a"), table("s", "b"))
    world.plugin.fail_after = 1
    assert scan(world, sid, table("s", "a"), status=503) == []
    assert world.call("GET", "/assets?kind=table")["total"] == 2
    assert "SOURCE_UNAVAILABLE" in world.call("GET", "/sources")[0]["last_scan_error"]


def test_schema_change_is_versioned(world):
    sid = world.source(table("s", "a"))
    assert scan(world, sid, table("s", "a", fields=("id", "name", "new"))) == ["schema_changed"]
    versions = world.call("GET", f"/assets/{world.id('s', 'a')}/history")
    assert [v["version"] for v in versions] == [2, 1]


def test_search_finds_fields_and_tags(world):
    world.source(table("s", "orders", fields=("id", "amount")), table("s", "people"))
    world.call("PATCH", f"/assets/{world.id('s', 'people')}/metadata", json={"tags": ["hr"]})
    names = lambda q: [a["name"] for a in world.call("GET", "/assets?" + q)["assets"]]
    assert names("q=amount") == ["orders"]
    assert names("tag=hr") == ["people"]


def test_remove_source_forgets_everything(world):
    sid = world.source(table("s", "a"))
    world.call("DELETE", f"/sources/{sid}", status=204)
    assert world.call("GET", "/assets")["total"] == 0


def test_due_sources(world):
    sid = world.source(table("s", "a"))
    assert world.rt.catalog.due_sources() == []
    world.rt.db.run("UPDATE sources SET last_scan_at='2020-01-01T00:00:00+00:00'")
    assert world.rt.catalog.due_sources() == [sid]
