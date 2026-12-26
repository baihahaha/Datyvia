"""Checks every plug-in must pass: what it declares is what it does.

Assertion messages never include data values, so this is safe on real sources.
"""

import json

from datyvia.core.models import Limits, ReadRequest, SampleRequest, narrow


def discover_all(session):
    assets, cursor = [], None
    while True:
        page = session.discover(cursor)
        assets += page.assets
        cursor = page.next_cursor
        if cursor is None:
            return assets


def check_discovery(plugin, assets):
    seen = set()
    for a in assets:
        path = tuple(a.path)
        assert path not in seen, "duplicate path"
        assert len(path) == 1 or path[:-1] in seen, "parent must come before child"
        seen.add(path)
        json.dumps(a.model_dump())
        caps = plugin.capabilities(a)
        assert narrow(plugin.manifest.capabilities, caps) == caps, "asset claims more than its plug-in"


def check_asset(plugin, session, asset, page_size=7):
    """Read, page, project and sample one asset."""
    caps, limits = plugin.capabilities(asset), Limits()
    first = session.read(asset, ReadRequest(limit=page_size), limits)
    json.dumps(first.model_dump(), allow_nan=False)
    assert len(first.rows) <= page_size, "limit was ignored"
    assert all(len(r) == len(first.fields) for r in first.rows), "row width differs from fields"
    if not caps["read"].pagination:
        assert first.next_cursor is None, "undeclared pagination"
    elif first.next_cursor:
        second = session.read(asset, ReadRequest(limit=page_size, cursor=first.next_cursor), limits)
        whole = session.read(asset, ReadRequest(limit=page_size * 2), limits)
        assert (first.rows + second.rows == whole.rows), "two pages differ from one page of the same rows"
    if first.fields and first.rows:
        name = first.fields[0].name
        one = session.read(asset, ReadRequest(fields=[name], limit=3), limits)
        assert [f.name for f in one.fields] == [name], "projection was ignored"
        value = first.rows[0][0]
        if "eq" in caps["read"].filter_operators and isinstance(value, (str, int)):
            hit = session.read(asset, ReadRequest(filter={"field": name, "op": "eq", "value": value}, limit=5), limits)
            assert hit.rows and all(r[0] == value for r in hit.rows), "eq filter gave wrong rows"
    if "sample" in caps:
        s = session.sample(asset, SampleRequest(limit=3), limits)
        assert len(s.rows) <= 3 and s.next_cursor is None and s.notes.get("method"), "sample must state its method"
