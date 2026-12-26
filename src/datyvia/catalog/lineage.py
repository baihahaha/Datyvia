"""Lineage storage and queries (architecture section 4.5)."""

from __future__ import annotations

import json
from typing import Any

from ..core.errors import InvalidRequest, NotFound
from ..platform.db import Database, now
from ..platform.identity import Caller
from .governance import Governance


class Lineage:
    def __init__(self, db: Database, governance: Governance):
        self._db = db
        self._gov = governance

    def graph(self, caller: Caller, asset_id: str, direction: str, depth: int) -> dict[str, Any]:
        """Known lineage. Assets the caller cannot browse are left out, and the
        walk stops there, so hidden names never leak."""
        self._gov.require(caller, "BROWSE", asset_id)
        here, there = ("downstream", "upstream") if direction == "upstream" else ("upstream", "downstream")
        nodes, edges = {asset_id}, []
        frontier = [asset_id]
        for _ in range(depth):
            following = []
            for node in frontier:
                for r in self._db.all(f"SELECT * FROM lineage WHERE {here}=?", node):
                    other = r[there]
                    if other.startswith("ast_") and not self._gov.allows(caller, "BROWSE", other):
                        continue
                    edges.append(dict(r))
                    if other not in nodes:
                        nodes.add(other)
                        following.append(other)
            frontier = following
        return {"nodes": [self._describe(n) for n in nodes], "edges": edges,
                "note": "Known lineage only. Unreported pipelines do not appear."}

    def _describe(self, node: str) -> dict[str, Any]:
        r = self._db.one("SELECT a.name, a.path, a.kind, s.name AS source FROM assets a"
                         " JOIN sources s ON s.id=a.source_id WHERE a.id=?", node)
        if not r:
            return {"id": node, "name": node.removeprefix("ext:"), "kind": "external"}
        return {"id": node, "name": r["name"], "path": json.loads(r["path"]), "kind": r["kind"],
                "source": r["source"]}

    def report(self, caller: Caller, event: dict[str, Any]) -> dict[str, Any]:
        """Accept an OpenLineage run or job event."""
        try:
            job = f"{event['job']['namespace']}/{event['job']['name']}"
            inputs = [(d["namespace"], d["name"]) for d in event.get("inputs") or []]
            outputs = [(d["namespace"], d["name"]) for d in event.get("outputs") or []]
        except (KeyError, TypeError) as e:
            raise InvalidRequest("not a valid OpenLineage event: job, inputs or outputs are malformed") from e
        if event.get("eventType", "COMPLETE") != "COMPLETE":
            return {"recorded": 0, "unmatched": []}  # only finished runs prove data moved

        downs = [(ds, self._match(caller, *ds)) for ds in outputs]
        known = [d for _, d in downs if d]
        if not known:
            raise NotFound("no output dataset matches an asset you can browse")
        for d in known:
            self._gov.require(caller, "MANAGE", d)
        ups = [(ds, self._match(caller, *ds)) for ds in inputs]
        external = lambda ds: f"ext:{ds[0]}/{ds[1]}"
        recorded = 0
        with self._db.transaction():
            for ds_up, up in ups:
                for ds_down, down in downs:
                    a, b = up or external(ds_up), down or external(ds_down)
                    if a != b:
                        recorded += 1
                        self._db.run("INSERT OR REPLACE INTO lineage VALUES (?,?,'reported',?,?)", a, b, job, now())
        return {"recorded": recorded, "unmatched": [external(ds) for ds, m in ups + downs if not m]}

    def _match(self, caller: Caller, namespace: str, name: str) -> str | None:
        """Match a dataset by source name or registered namespace. OpenLineage
        names Postgres tables database.schema.table, so a leading part may be extra."""
        source = self._db.one("SELECT id FROM sources WHERE name=? OR lineage_namespace=?", namespace, namespace)
        if not source:
            return None
        parts = name.split(".")
        for path in (parts, parts[1:]):
            r = path and self._db.one("SELECT id FROM assets WHERE source_id=? AND path=?", source["id"],
                                      json.dumps(path, separators=(",", ":")))
            if r and self._gov.allows(caller, "BROWSE", r["id"]):
                return r["id"]
        return None
