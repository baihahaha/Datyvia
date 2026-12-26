"""Applies a completed scan to the catalog: matching, history and change events."""

from __future__ import annotations

import json
import secrets
from collections import Counter
from typing import Any

from ..core.models import AssetDescriptor, LineagePair
from ..platform.db import Database, now


def _dump(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _structure(facets: dict[str, Any]) -> str:
    """The parts whose change matters to consumers. Row estimates do not count."""
    return _dump({k: facets[k] for k in ("schema", "constraints", "vector") if k in facets})


def apply_scan(db: Database, source_id: str, found: list[AssetDescriptor],
               lineage: list[LineagePair]) -> dict[str, int]:
    """Record a complete scan. Callers must never pass a partial one."""
    counts: Counter[str] = Counter()
    at = now()

    def event(asset_id: str, type_: str, **detail: Any) -> None:
        counts[type_] += 1
        db.run("INSERT INTO changes (at,asset_id,source_id,type,detail) VALUES (?,?,?,?,?)",
               at, asset_id, source_id, type_, _dump(detail))

    with db.transaction():
        existing = [dict(r) for r in db.all("SELECT * FROM assets WHERE source_id=?", source_id)]
        by_path = {r["path"]: r for r in existing}
        found_paths = {_dump(a.path) for a in found}
        # Only assets that vanished from their old location can have been renamed.
        vanished = {r["native_id"]: r for r in existing if r["native_id"] and r["path"] not in found_paths}
        ids: dict[str, str] = {}

        for asset in sorted(found, key=lambda a: len(a.path)):
            path = _dump(asset.path)
            parent_id = ids.get(_dump(asset.path[:-1]))
            structure = _structure(asset.facets)
            old = by_path.get(path) or (vanished.pop(asset.native_id, None) if asset.native_id else None)

            if old is None:
                asset_id = "ast_" + secrets.token_hex(6)
                db.run("INSERT INTO assets VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", asset_id, source_id, parent_id,
                       asset.kind, asset.name, path, asset.native_id, _dump(asset.facets),
                       _dump(asset.native_properties), "active", at, at)
                db.run("INSERT INTO schema_versions VALUES (?,1,?,?)", asset_id, structure, at)
                event(asset_id, "created", path=asset.path)
            else:
                asset_id = old["id"]
                if old["status"] == "missing":
                    event(asset_id, "restored", path=asset.path)
                if old["path"] != path:
                    event(asset_id, "renamed", old_path=json.loads(old["path"]), path=asset.path)
                elif old["native_id"] and asset.native_id and old["native_id"] != asset.native_id:
                    event(asset_id, "recreated", path=asset.path)
                if _structure(json.loads(old["facets"])) != structure:
                    db.run("INSERT INTO schema_versions SELECT ?, MAX(version)+1, ?, ? FROM schema_versions"
                           " WHERE asset_id=?", asset_id, structure, at, asset_id)
                    event(asset_id, "schema_changed", path=asset.path)
                db.run("UPDATE assets SET parent_id=?,kind=?,name=?,path=?,native_id=?,facets=?,"
                       "native_properties=?,status='active',last_seen_at=? WHERE id=?",
                       parent_id, asset.kind, asset.name, path, asset.native_id, _dump(asset.facets),
                       _dump(asset.native_properties), at, asset_id)
            ids[path] = asset_id

        seen = set(ids.values())
        for row in existing:
            if row["id"] not in seen and row["status"] != "missing":
                db.run("UPDATE assets SET status='missing' WHERE id=?", row["id"])
                event(row["id"], "missing", path=json.loads(row["path"]))

        db.run("DELETE FROM lineage WHERE origin='extracted' AND downstream IN"
               " (SELECT id FROM assets WHERE source_id=?)", source_id)
        for pair in lineage:
            up, down = ids.get(_dump(pair.upstream)), ids.get(_dump(pair.downstream))
            if up and down and up != down:
                db.run("INSERT OR REPLACE INTO lineage VALUES (?,?,'extracted','',?)", up, down, at)

    counts["assets"] = len(found)
    return dict(counts)
