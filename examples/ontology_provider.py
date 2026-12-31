"""How an ontology platform can use Datyvia: a trial consumer.

It offers the three calls such a platform needs (`assets`, `profile`, `fetch`)
using nothing but Datyvia's public HTTP interface, and it imports nothing from
Datyvia or from any ontology product. Copy it and adapt it.

The consumer saves a reference for each asset it maps. A reference names the
version the mapping was made for, so Datyvia refuses to answer once that version
is gone. `review` then says whether the mapped fields are still the same.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import httpx

OPERATORS = {"eq": "eq", "lt": "lt", "le": "lte", "gt": "gt", "ge": "gte", "in": "in"}
KEYS_PER_REQUEST = 100
LOCAL_ROWS = 10_000  # the most this provider reads to do work the source cannot


class DatyviaError(Exception):
    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(f"{code}: {message}")
        self.code, self.details = code, details or {}


class Datyvia:
    """A minimal client. `http` needs a base URL and an Authorization header."""

    def __init__(self, http: httpx.Client):
        self._http = http

    def call(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        try:
            r = self._http.request(method, "/v1" + path, json=body)
        except httpx.HTTPError as e:
            raise DatyviaError("SOURCE_UNAVAILABLE", "Datyvia could not be reached") from e
        if r.status_code >= 400:
            e = r.json()["error"]
            raise DatyviaError(e["code"], e["message"], e.get("details"))
        return r.json()


# --- references: what the consumer stores next to its mapping -------------------


def reference(api: Datyvia, source: str, path: list[str]) -> dict[str, Any]:
    """Point at the asset as it is now. Safe to store: it holds no credentials."""
    found = api.call("POST", "/resolve", {"source": source, "path": path})
    return {k: found[k] for k in ("asset_id", "generation", "schema_version")}


def review(api: Datyvia, ref: dict[str, Any], used: list[str]) -> dict[str, Any]:
    """Compare a saved reference with the asset as it is now.

    `same` needs nothing. `compatible` means that nothing the mapping relies on
    changed: the fields in use, the keys that identify a row, and the links from
    those fields. The reference can then move to `current`. Anything else needs
    a person, and `problems` says why.
    """
    asset = api.call("GET", f"/assets/{ref['asset_id']}")
    current = {k: asset[k] for k in ("asset_id", "generation", "schema_version")}
    if asset["status"] != "active":
        return {"status": "missing", "problems": ["the asset is no longer in its source"], "current": current}
    if current == ref:
        return {"status": "same", "problems": [], "current": current}
    versions = {v["version"]: v for v in api.call("GET", f"/assets/{ref['asset_id']}/history")}
    problems = []
    if current["generation"] != ref["generation"]:
        problems.append("the asset was replaced by another one with the same name")
    if ref["schema_version"] in versions and current["schema_version"] in versions:
        problems += _differences(versions[ref["schema_version"]], versions[current["schema_version"]], used)
    else:
        problems.append("the version the mapping was made for is not known")
    return {"status": "incompatible" if problems else "compatible", "problems": problems, "current": current}


def _differences(old: dict[str, Any], new: dict[str, Any], used: list[str]) -> list[str]:
    before, now = ({f["name"]: f for f in v.get("schema", {}).get("fields", [])} for v in (old, new))
    problems = []
    for name in used:
        if name not in before:
            problems.append(f"field '{name}' was not there when the mapping was made")
        elif name not in now:
            problems.append(f"field '{name}' is gone")
        else:
            was, is_ = before[name], now[name]
            if (was["native_type"], was["type"]) != (is_["native_type"], is_["type"]):
                problems.append(f"field '{name}' changed from {was['native_type']} to {is_['native_type']}")
            if was.get("nullable") is False and is_.get("nullable") is not False:
                problems.append(f"field '{name}' can now be empty")
    keys, new_keys = old.get("constraints", {}), new.get("constraints", {})
    # Without its key, a table can hold the same object twice, whichever fields are used.
    if sorted(keys.get("primary_key", [])) != sorted(new_keys.get("primary_key", [])):
        problems.append("the primary key changed")
    for fields in keys.get("unique", []):
        if set(fields) & set(used) and sorted(fields) not in [sorted(f) for f in new_keys.get("unique", [])]:
            problems.append(f"{', '.join(fields)} may no longer be unique")
    if _links(keys, used) != _links(new_keys, used):
        problems.append("the links to other assets changed")
    return problems


def _links(constraints: dict[str, Any], used: list[str]) -> list[str]:
    return sorted(json.dumps([k["fields"], k["references"]], sort_keys=True)
                  for k in constraints.get("foreign_keys", []) if set(k["fields"]) & set(used))


def _decode(value: Any, type_: str) -> Any:
    """Exact numbers travel as text, because JSON numbers would lose digits."""
    if value is None:
        return None
    return int(value) if type_ == "int64" else Decimal(value) if type_ == "decimal" else value


def _encode(value: Any) -> Any:
    return value if isinstance(value, (str, int, float, bool)) else str(value)


# --- the provider -----------------------------------------------------------------


@dataclass
class Column:
    name: str
    type: str
    nullable: bool = True
    primary_key: bool = False


@dataclass
class Asset:
    name: str
    columns: list[Column]
    foreign_keys: list[tuple[str, str, str]] = field(default_factory=list)  # column, asset, column
    description: str = ""

    def column(self, name: str) -> Column | None:
        return next((c for c in self.columns if c.name == name), None)


class DatyviaProvider:
    """One source. `references` maps an asset name, such as `shop.orders`, to its saved reference.

    `unavailable` is the platform's own exception for a source that cannot answer.
    It is raised whenever an answer would be wrong or incomplete.
    """

    def __init__(self, api: Datyvia, references: dict[str, dict[str, Any]],
                 unavailable: type[Exception] = RuntimeError):
        self._api, self._references, self._unavailable = api, references, unavailable
        self._assets: dict[str, Asset] | None = None
        self._abilities: dict[str, dict[str, Any]] = {}

    def _call(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        try:
            return self._api.call(method, path, body)
        except DatyviaError as e:
            raise self._unavailable(str(e)) from e

    def _pin(self, name: str) -> dict[str, int]:
        ref = self._references[name]
        return {"expected_generation": ref["generation"], "expected_schema_version": ref["schema_version"]}

    def assets(self) -> list[Asset]:
        if self._assets is None:
            self._assets = {n: self._describe(n) for n in self._references}
        return list(self._assets.values())

    def refresh(self) -> None:
        self._assets, self._abilities = None, {}

    def _can(self, name: str) -> dict[str, Any]:
        """What this asset's `read` supports. Answered without contacting the source."""
        if name not in self._abilities:
            found = self._call("GET", f"/assets/{self._references[name]['asset_id']}/capabilities")
            self._abilities[name] = found["operations"].get("read", {"filter_operators": [], "sort": False})
        return self._abilities[name]

    def asset(self, name: str) -> Asset:
        self.assets()
        return self._assets[name]

    def _describe(self, name: str) -> Asset:
        a = self._call("GET", f"/assets/{self._references[name]['asset_id']}")
        keys = a["facets"].get("constraints", {})
        primary = keys.get("primary_key", [])
        columns = [Column(f["name"], f["type"].upper(), f.get("nullable") is not False, f["name"] in primary)
                   for f in a["facets"].get("schema", {}).get("fields", [])]
        links = [(mine, ".".join(k["references"]["path"]), theirs) for k in keys.get("foreign_keys", [])
                 for mine, theirs in zip(k["fields"], k["references"]["fields"])]
        return Asset(name, columns, links, a["description"] or "")

    def profile(self, name: str) -> dict[str, dict[str, Any]]:
        p = self._call("POST", f"/assets/{self._references[name]['asset_id']}/profile", self._pin(name))
        result: dict[str, dict[str, Any]] = {"*": {"rows": p["notes"]["rows_profiled"]}}
        for column, nulls, distinct, *_ in p["rows"]:
            result[column] = {"distinct": distinct, "nulls": nulls}
        return result

    def fetch(self, name: str, columns: list[str], where: Any = (), order_by: Any = (),
              limit: int | None = None, offset: int = 0) -> list[dict[str, Any]]:
        """Every matching row, or an exception. Never a silently shortened answer.

        Each condition has `column`, `op` and `value`. Empty values sort last. If
        the source cannot sort or exclude values, this reads what matches, up to
        a fixed number of rows, and does that part itself.
        """
        can = self._can(name)
        excluded = [c for c in where if c.op == "not-in" and "ne" not in can["filter_operators"]]
        if excluded or (order_by and not can["sort"]):
            needed = dict.fromkeys([*columns, *(c.column for c in excluded), *(f for f, _ in order_by)])
            rows = self.fetch(name, list(needed), [c for c in where if c not in excluded], limit=LOCAL_ROWS + 1)
            if len(rows) > LOCAL_ROWS:
                raise self._unavailable(f"{name} cannot sort or exclude values itself, and more than {LOCAL_ROWS}"
                                        " rows match. Add a filter it supports.")
            for c in excluded:
                rows = [r for r in rows if r[c.column] is not None and r[c.column] not in c.value]
            for f, down in reversed(order_by):
                rows = sorted((r for r in rows if r[f] is not None), key=lambda r: r[f], reverse=down) \
                    + [r for r in rows if r[f] is None]
            end = None if limit is None else offset + limit
            return [{c: r[c] for c in dict.fromkeys(columns)} for r in rows[offset:end]]
        for i, c in enumerate(where):
            if c.op == "in" and not c.value:
                return []
            if c.op == "in" and len(c.value) > KEYS_PER_REQUEST:
                if order_by or limit is not None:
                    raise self._unavailable("an ordered or limited fetch takes at most 100 keys")
                rest, keys = [*where[:i], *where[i + 1:]], list(c.value)
                return [row for n in range(0, len(keys), KEYS_PER_REQUEST) for row in self.fetch(
                    name, columns, [*rest, type(c)(c.column, "in", keys[n:n + KEYS_PER_REQUEST])])]
        filters = []
        for c in where:
            if c.op == "not-in":  # Datyvia has no such operator, but all conditions must hold
                filters += [{"field": c.column, "op": "ne", "value": _encode(v)} for v in c.value]
            else:
                filters.append({"field": c.column, "op": OPERATORS[c.op],
                                "value": [_encode(v) for v in c.value] if c.op == "in" else _encode(c.value)})
        wanted = None if limit is None else offset + limit
        body = {"fields": list(dict.fromkeys(columns)), "filter": filters or None, **self._pin(name),
                "sort": [{"field": f, "direction": "desc" if down else "asc"} for f, down in order_by],
                "limit": 1000 if wanted is None else max(1, min(wanted, 1000))}
        rows: list[dict[str, Any]] = []
        while True:
            page = self._call("POST", f"/assets/{self._references[name]['asset_id']}/read", body)
            rows += [{f["name"]: _decode(v, f["type"]) for f, v in zip(page["fields"], r)} for r in page["rows"]]
            if wanted is not None and len(rows) >= wanted:
                return rows[offset:wanted]
            if page["truncated"]:
                raise self._unavailable(f"{name} has more rows than one request returns, and no key to page by")
            if not page["next_cursor"]:
                return rows[offset:]
            body["cursor"] = page["next_cursor"]
