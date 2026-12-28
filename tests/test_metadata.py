"""The metadata contract that every scan must meet."""

import pytest
from memory_plugin import MemoryPlugin

from datyvia.connector.registry import PluginRegistry
from datyvia.core.metadata import validate_scan
from datyvia.core.models import AssetDescriptor

FIELD = {"name": "id", "type": "int64", "native_type": "bigint"}


def check(kind="table", path=("a",), **facets):
    return validate_scan([AssetDescriptor(kind=kind, path=list(path), facets=facets)], {})


def schema(*fields, **kw):
    return {"origin": "declared", "fields": list(fields), **kw}


def test_valid_facets_get_a_version():
    a = AssetDescriptor(kind="table", path=["a"], facets={
        "schema": schema(FIELD), "constraints": {"primary_key": ["id"]}, "statistics": {"estimated_rows": 0},
        "vector": {"dimension": 3, "metric": "cosine"}, "acme.graph": {"anything": [1]}})
    assert validate_scan([a], {}) is None
    assert a.facets["schema"] == {"version": 1, **schema(FIELD)}
    assert "version" not in a.facets["acme.graph"]


@pytest.mark.parametrize("facets,where", [
    ({"schema": schema({**FIELD, "type": "bigint"})}, "facets.schema.fields.0.type"),
    ({"schema": schema({"name": "id"})}, "facets.schema.fields.0"),
    ({"schema": schema(FIELD, FIELD)}, "unique"),
    ({"schema": schema(FIELD, extra=1)}, "facets.schema.extra"),
    ({"schema": schema(FIELD, version=2)}, "facets.schema.version"),
    ({"schema": {"origin": "inferred", "fields": []}}, "sample_size"),
    ({"schema": schema(FIELD, sample_size=5)}, "sample_size"),
    ({"schema": schema(FIELD), "constraints": {"primary_key": ["nope"]}}, "unknown fields: nope"),
    ({"schema": schema(FIELD), "constraints": {"foreign_keys": [
        {"fields": ["id"], "references": {"path": ["b"], "fields": ["x", "y"]}}]}}, "same number"),
    ({"vector": {"dimension": 0, "metric": "cosine"}}, "facets.vector.dimension"),
    ({"statistics": {"estimated_rows": -1}}, "facets.statistics.estimated_rows"),
    ({"profile": {}}, "unknown facet 'profile'")])
def test_malformed_facets_are_refused(facets, where):
    assert where in check(**facets)


def test_kinds_and_hierarchy():
    asset = lambda *path: AssetDescriptor(kind="container", path=list(path))
    assert check(kind="acme.graph") is None
    assert "unknown kind" in check(kind="graph")
    assert "empty path" in check(path=())
    assert "empty path" in check(path=("",))
    assert "twice" in validate_scan([asset("a"), asset("a")], {})
    assert "parent" in validate_scan([asset("a", "b"), asset("a")], {})


def test_problem_never_repeats_the_value():
    assert "SECRET" not in check(schema=schema({**FIELD, "type": "SECRET"}))
    assert "SECRET" not in check(statistics={"estimated_rows": "SECRET"})


def test_outdated_plugin_is_refused():
    plugin = MemoryPlugin()
    plugin.manifest = plugin.manifest.model_copy(update={"contract_version": 1})
    with pytest.raises(RuntimeError, match="contract 1"):
        PluginRegistry({"memory": plugin})


def test_new_contract_version_is_not_a_schema_change(world):
    """Catalogs from before facet versions must not report every asset as changed."""
    from memory_plugin import table
    sid = world.source(table("s", "a"))
    world.rt.db.run("""UPDATE assets SET facets = replace(facets, ',"version":1', '')""")
    assert '"version"' not in world.rt.db.one("SELECT facets FROM assets WHERE name='a'")["facets"]
    assert world.call("POST", f"/sources/{sid}/scan") == {"assets": 2}
    assert '"version"' in world.rt.db.one("SELECT facets FROM assets WHERE name='a'")["facets"]
