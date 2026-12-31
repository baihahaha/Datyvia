"""Applies a completed scan to the catalog: matching, history and change events."""

from __future__ import annotations

import json
import secrets
from collections import Counter
from typing import TYPE_CHECKING, Any

from ..core.errors import NotFound
from ..core.models import AssetDescriptor, LineagePair, Origin
from ..platform.db import Database, now
from .governance import Governance

if TYPE_CHECKING:
    from .service import SourceRef


def _dump(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _structure(facets: dict[str, Any]) -> str:
    """The parts whose change matters to consumers, who may refuse to use another
    version. Row estimates and field comments do not count, and neither does a
    new contract version, which changes no asset."""
    parts = {k: {name: v for name, v in facets[k].items() if name != "version"}
             for k in ("schema", "constraints", "vector") if k in facets}
    if "schema" in parts:
        parts["schema"]["fields"] = [{k: v for k, v in f.items() if k != "description"}
                                     for f in parts["schema"]["fields"]]
    return _dump(parts)


def _is_new_generation(old: dict[str, Any], asset: AssetDescriptor) -> bool:
    """Whether the asset at a known location is a different physical one.

    A changed native ID proves it. Without native IDs there is no proof, so an
    asset that changed kind, or vanished and came back, is assumed to be new.
    A source that offers no evidence at all cannot show a rebuild.
    """
    if old["kind"] != asset.kind:
        return True
    if old["native_id"] and asset.native_id:
        return old["native_id"] != asset.native_id
    return old["status"] == "missing"


def _new_fields(old_facets: str, asset: AssetDescriptor) -> list[str]:
    before = json.loads(old_facets).get("schema", {}).get("fields", [])
    known = {f["name"] for f in before}
    return [f["name"] for f in asset.facets.get("schema", {}).get("fields", []) if f["name"] not in known]


def _upstreams(db: Database, source_id: str) -> dict[str, set[str]]:
    result: dict[str, set[str]] = {}
    for r in db.all("SELECT upstream, downstream FROM lineage WHERE origin='extracted' AND downstream IN"
                    " (SELECT id FROM assets WHERE source_id=?)", source_id):
        result.setdefault(r["downstream"], set()).add(r["upstream"])
    return result


def apply_scan(db: Database, governance: Governance, scanned: SourceRef, scan_number: int,
               found: list[AssetDescriptor], lineage: list[LineagePair], origin: Origin) -> dict[str, int]:
    """Record a complete scan. Callers must never pass a partial one."""
    counts: Counter[str] = Counter()
    at, source_id = now(), scanned.id

    def event(asset_id: str, type_: str, **detail: Any) -> None:
        counts[type_] += 1
        db.run("INSERT INTO changes (at,asset_id,source_id,type,detail) VALUES (?,?,?,?,?)",
               at, asset_id, source_id, type_, _dump(detail))

    with db.transaction():
        source = db.one("SELECT scan_applied, target, config FROM sources WHERE id=?", source_id)
        if not source:
            raise NotFound("the source was removed during the scan")
        if source["scan_applied"] > scan_number:
            return {"superseded": 1}  # a scan that started later already finished
        if json.loads(source["config"]) != scanned.config:
            return {"superseded": 1}  # this describes what the old settings led to
        # In another place, equal names and native IDs prove nothing.
        moved = source["target"] not in (None, origin.target)
        db.run("UPDATE sources SET scan_applied=?,connection=?,target=?,last_scan_at=?,last_scan_status='ok',"
               "last_scan_error=NULL WHERE id=?", scan_number, origin.connection, origin.target, at, source_id)
        reasons: dict[str, list[str]] = {}
        existing = [dict(r) for r in db.all("SELECT * FROM assets WHERE source_id=?", source_id)]
        by_path = {r["path"]: r for r in existing}
        found_paths = {_dump(a.path) for a in found}
        # Only assets that vanished from their old location can have been renamed.
        vanished = {r["native_id"]: r for r in existing
                    if r["native_id"] and r["path"] not in found_paths and not moved}
        ids: dict[str, str] = {}
        # A scan may add protection but never remove it. Only a person can.
        was_sensitive = {r["id"] for r in existing if governance.is_sensitive(r["id"])}
        holder = {r["native_id"]: r["id"] for r in existing if r["native_id"]}
        drew_on = _upstreams(db, source_id)

        def keep_sensitive(asset_id: str, path: list[str]) -> None:
            db.run("INSERT INTO curated (asset_id,sensitive) VALUES (?,1)"
                   " ON CONFLICT (asset_id) DO UPDATE SET sensitive=1", asset_id)
            event(asset_id, "sensitivity_kept", path=path)

        for asset in sorted(found, key=lambda a: len(a.path)):
            path = _dump(asset.path)
            parent_id = ids.get(_dump(asset.path[:-1]))
            structure = _structure(asset.facets)
            old = by_path.get(path) or (vanished.pop(asset.native_id, None) if asset.native_id else None)

            if old is None:
                asset_id = "ast_" + secrets.token_hex(6)
                db.run("INSERT INTO assets (id,source_id,parent_id,kind,name,path,native_id,facets,native_properties,"
                       "status,first_seen_at,last_seen_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", asset_id, source_id, parent_id,
                       asset.kind, asset.name, path, asset.native_id, _dump(asset.facets),
                       _dump(asset.native_properties), "active", at, at)
                db.run("INSERT INTO schema_versions VALUES (?,1,?,?)", asset_id, structure, at)
                event(asset_id, "created", path=asset.path)
                # A known table renamed away while a new one took its place.
                if asset.native_id and holder.get(asset.native_id) in was_sensitive:
                    keep_sensitive(asset_id, asset.path)
            else:
                asset_id = old["id"]
                generation, version = old["generation"], old["schema_version"]
                if old["status"] == "missing":
                    event(asset_id, "restored", path=asset.path)
                if old["path"] != path:
                    event(asset_id, "renamed", old_path=json.loads(old["path"]), path=asset.path)
                elif moved or _is_new_generation(old, asset):
                    generation += 1
                    event(asset_id, "recreated", path=asset.path, generation=generation)
                    reasons.setdefault(asset_id, []).append(
                        "The source now leads to another place." if moved else "The asset was replaced in the source.")
                if _structure(json.loads(old["facets"])) != structure:
                    version += 1
                    db.run("INSERT INTO schema_versions VALUES (?,?,?,?)", asset_id, version, structure, at)
                    added = _new_fields(old["facets"], asset)
                    event(asset_id, "schema_changed", path=asset.path, schema_version=version, added_fields=added)
                    if added:
                        reasons.setdefault(asset_id, []).append(f"New fields: {', '.join(added)}.")
                db.run("UPDATE assets SET parent_id=?,kind=?,name=?,path=?,native_id=?,facets=?,"
                       "native_properties=?,status='active',last_seen_at=?,generation=?,schema_version=? WHERE id=?",
                       parent_id, asset.kind, asset.name, path, asset.native_id, _dump(asset.facets),
                       _dump(asset.native_properties), at, generation, version, asset_id)
            ids[path] = asset_id

        seen = set(ids.values())
        for row in existing:
            if row["id"] not in seen and row["status"] != "missing":
                db.run("UPDATE assets SET status='missing' WHERE id=?", row["id"])
                event(row["id"], "missing", path=json.loads(row["path"]))
        if moved:  # an ID from the old place must not match one in the new place later
            db.run("UPDATE assets SET native_id=NULL WHERE source_id=? AND status='missing'", source_id)

        db.run("DELETE FROM lineage WHERE origin='extracted' AND downstream IN"
               " (SELECT id FROM assets WHERE source_id=?)", source_id)
        for pair in lineage:
            up, down = ids.get(_dump(pair.upstream)), ids.get(_dump(pair.downstream))
            if up and down and up != down:
                db.run("INSERT OR REPLACE INTO lineage VALUES (?,?,'extracted','',?)", up, down, at)

        # From here on, sensitivity reflects the new containers and lineage.
        paths = {asset_id: json.loads(path) for path, asset_id in ids.items()}
        for asset_id in sorted(was_sensitive & seen, key=lambda i: paths[i]):
            if not governance.is_sensitive(asset_id):
                keep_sensitive(asset_id, paths[asset_id])
        known = {r["id"] for r in existing}
        for asset_id, sources in _upstreams(db, source_id).items():
            if asset_id in known and any(governance.is_sensitive(s) for s in sources - drew_on.get(asset_id, set())):
                reasons.setdefault(asset_id, []).append("It now draws on other sensitive data.")
        for asset_id, why in reasons.items():
            if governance.is_sensitive(asset_id):
                pending = json.loads(db.one("SELECT review FROM assets WHERE id=?", asset_id)["review"] or "[]")
                pending += [w for w in why if w not in pending]
                # A new ID even if the words are the same: this is something nobody has reviewed yet.
                db.run("UPDATE assets SET review=?,review_id=? WHERE id=?", _dump(pending),
                       "rev_" + secrets.token_hex(6), asset_id)
                event(asset_id, "review_required", reasons=pending)

    counts["assets"] = len(found)
    return dict(counts)
