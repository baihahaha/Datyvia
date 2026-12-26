"""The Data Catalog: sources, assets, search, history and change feed."""

from __future__ import annotations

import json
import secrets
from dataclasses import dataclass
from typing import Any, Protocol

from ..core.errors import DatyviaError, InvalidRequest, NotFound, PermissionDenied
from ..core.models import AssetDescriptor, LineagePair
from ..platform.db import Database, now
from ..platform.identity import Caller
from .discovery import apply_scan
from .governance import Governance
from .lineage import Lineage


@dataclass(frozen=True)
class SourceRef:
    """What the Connector needs to open a source. Holds references, not secrets."""

    id: str
    name: str
    plugin: str
    config: dict[str, Any]
    secret_refs: dict[str, str]


class DiscoveryPort(Protocol):
    """The only thing the Catalog may ask of the Connector."""

    def discover(self, source: SourceRef) -> tuple[list[AssetDescriptor], list[LineagePair]]: ...


class Catalog:
    def __init__(self, db: Database):
        self._db = db
        self.governance = Governance(db)
        self.lineage = Lineage(db, self.governance)

    # --- the Connector's only entry points ---

    def resolve_and_authorize(self, caller: Caller, privilege: str, asset_id: str) -> tuple[SourceRef, AssetDescriptor]:
        self.governance.require(caller, privilege, asset_id)
        row = self._db.one("SELECT * FROM assets WHERE id=?", asset_id)
        return self.source_ref(row["source_id"]), AssetDescriptor(
            kind=row["kind"], path=json.loads(row["path"]), native_id=row["native_id"],
            facets=json.loads(row["facets"]), native_properties=json.loads(row["native_properties"]))

    def authorize_source(self, caller: Caller, privilege: str, source_id: str) -> SourceRef:
        self.governance.require(caller, privilege, source_id)
        return self.source_ref(source_id)

    # --- sources ---

    def source_ref(self, source_id: str) -> SourceRef:
        r = self._db.one("SELECT * FROM sources WHERE id=?", source_id)
        if not r:
            raise NotFound(f"{source_id} was not found")
        return SourceRef(r["id"], r["name"], r["plugin"], json.loads(r["config"]), json.loads(r["secret_refs"]))

    def register_source(self, caller: Caller, name: str, plugin: str, config: dict[str, Any],
                        secret_refs: dict[str, str], lineage_namespace: str | None = None,
                        scan_interval_hours: int | None = 24) -> str:
        if not caller.is_admin:
            raise PermissionDenied("only an administrator can register sources")
        if self._db.one("SELECT 1 FROM sources WHERE name=?", name):
            raise InvalidRequest(f"source '{name}' already exists")
        source_id = "src_" + secrets.token_hex(6)
        self._db.run("INSERT INTO sources (id,name,plugin,config,secret_refs,lineage_namespace,scan_interval_hours)"
                     " VALUES (?,?,?,?,?,?,?)", source_id, name, plugin, json.dumps(config),
                     json.dumps(secret_refs), lineage_namespace, scan_interval_hours)
        return source_id

    def remove_source(self, caller: Caller, source_id: str) -> None:
        """Forget a source and everything cataloged under it. The source itself is untouched."""
        self.governance.require(caller, "BROWSE", source_id)
        if not caller.is_admin:
            raise PermissionDenied("only an administrator can remove sources")
        with self._db.transaction():
            mine = "(SELECT id FROM assets WHERE source_id=?)"
            self._db.run(f"DELETE FROM lineage WHERE upstream IN {mine} OR downstream IN {mine}", source_id, source_id)
            self._db.run(f"DELETE FROM grants WHERE target_id=? OR target_id IN {mine}", source_id, source_id)
            self._db.run("DELETE FROM sources WHERE id=?", source_id)

    def list_sources(self, caller: Caller) -> list[dict[str, Any]]:
        rows = self._db.all(
            "SELECT id,name,plugin,scan_interval_hours,last_scan_at,last_scan_status,last_scan_error,"
            "(SELECT count(*) FROM assets a WHERE a.source_id=s.id AND a.status='active') AS assets"
            " FROM sources s ORDER BY name")
        return [dict(r) for r in rows if self.governance.allows(caller, "BROWSE", r["id"])]

    def scan(self, source_id: str, connector: DiscoveryPort) -> dict[str, int]:
        source = self.source_ref(source_id)
        try:
            found, lineage = connector.discover(source)
        except DatyviaError as e:
            # Nothing is applied, so a failed scan can never remove assets.
            self._db.run("UPDATE sources SET last_scan_at=?,last_scan_status='failed',last_scan_error=? WHERE id=?",
                         now(), f"{e.code}: {e.message}", source_id)
            raise
        result = apply_scan(self._db, source_id, found, lineage)
        self._db.run("UPDATE sources SET last_scan_at=?,last_scan_status='ok',last_scan_error=NULL WHERE id=?",
                     now(), source_id)
        return result

    def due_sources(self) -> list[str]:
        rows = self._db.all(
            "SELECT id FROM sources WHERE scan_interval_hours IS NOT NULL AND (last_scan_at IS NULL OR"
            " julianday(last_scan_at) + scan_interval_hours/24.0 <= julianday('now'))")
        return [r["id"] for r in rows]

    # --- assets ---

    def _public(self, row: Any) -> dict[str, Any]:
        return {
            "asset_id": row["id"], "source_id": row["source_id"], "source": row["source"],
            "parent_id": row["parent_id"], "kind": row["kind"], "name": row["name"],
            "locator": {"path": json.loads(row["path"])}, "status": row["status"],
            "last_seen_at": row["last_seen_at"], **self.governance.curated(row["id"]),
        }

    def get_asset(self, caller: Caller, asset_id: str) -> dict[str, Any]:
        self.governance.require(caller, "BROWSE", asset_id)
        row = self._db.one("SELECT a.*, s.name AS source FROM assets a JOIN sources s ON s.id=a.source_id"
                           " WHERE a.id=?", asset_id)
        if not row:
            raise NotFound(f"{asset_id} was not found")
        result = {**self._public(row), "native_id": row["native_id"], "facets": json.loads(row["facets"]),
                  "native_properties": json.loads(row["native_properties"]),
                  "treated_as_sensitive": self.governance.is_sensitive(asset_id),
                  "can_read": self.governance.allows(caller, "READ", asset_id),
                  "can_manage": self.governance.allows(caller, "MANAGE", asset_id)}
        # A profile holds real values, so it needs READ like the data itself.
        if result["can_read"]:
            p = self._db.one("SELECT * FROM profiles WHERE asset_id=?", asset_id)
            if p:
                result["facets"]["profile"] = {**json.loads(p["result"]), "profiled_at": p["profiled_at"]}
        return result

    def search(self, caller: Caller, q: str = "", kind: str | None = None, tag: str | None = None,
               source_id: str | None = None, include_missing: bool = False,
               limit: int = 50, offset: int = 0) -> dict[str, Any]:
        rows = self._db.all("SELECT a.*, s.name AS source FROM assets a JOIN sources s ON s.id=a.source_id"
                            " ORDER BY s.name, a.path")
        words = q.lower().split()
        hits = []
        for row in rows:
            if (kind and row["kind"] != kind) or (source_id and row["source_id"] != source_id):
                continue
            if row["status"] != "active" and not include_missing:
                continue
            if not self.governance.allows(caller, "BROWSE", row["id"]):
                continue
            item = self._public(row)
            if tag and tag not in item["tags"]:
                continue
            fields = [f["name"] for f in json.loads(row["facets"]).get("schema", {}).get("fields", [])]
            text = " ".join([row["source"], *item["locator"]["path"], item["description"] or "",
                             *item["tags"], *fields]).lower()
            if not all(w in text for w in words):
                continue
            score = sum(w in row["name"].lower() for w in words)
            hits.append((-score, item))
        hits.sort(key=lambda h: h[0])  # stable, so equal scores keep path order
        return {"total": len(hits), "assets": [i for _, i in hits[offset:offset + limit]]}

    def children(self, caller: Caller, parent_id: str) -> list[dict[str, Any]]:
        self.governance.require(caller, "BROWSE", parent_id)
        where = "a.parent_id=?" if parent_id.startswith("ast_") else "a.source_id=? AND a.parent_id IS NULL"
        rows = self._db.all("SELECT a.*, s.name AS source FROM assets a JOIN sources s ON s.id=a.source_id"
                            f" WHERE {where} ORDER BY a.name", parent_id)
        return [self._public(r) for r in rows if self.governance.allows(caller, "BROWSE", r["id"])]

    def resolve(self, caller: Caller, source: str, path: list[str]) -> str:
        r = self._db.one("SELECT a.id FROM assets a JOIN sources s ON s.id=a.source_id WHERE (s.name=? OR s.id=?)"
                         " AND a.path=?", source, source, json.dumps(path, separators=(",", ":")))
        if not r or not self.governance.allows(caller, "BROWSE", r["id"]):
            raise NotFound("no asset at that location")
        return r["id"]

    def history(self, caller: Caller, asset_id: str) -> list[dict[str, Any]]:
        self.governance.require(caller, "BROWSE", asset_id)
        rows = self._db.all("SELECT version, structure, observed_at FROM schema_versions WHERE asset_id=?"
                            " ORDER BY version DESC", asset_id)
        return [{"version": r["version"], "observed_at": r["observed_at"], **json.loads(r["structure"])} for r in rows]

    def changes(self, caller: Caller, after: int = 0, limit: int = 100) -> dict[str, Any]:
        rows = self._db.all("SELECT * FROM changes WHERE seq>? ORDER BY seq LIMIT ?", after, limit)
        visible = [{**dict(r), "detail": json.loads(r["detail"])} for r in rows
                   if self.governance.allows(caller, "BROWSE", r["asset_id"])]
        # The position moves past hidden events too, so a reader never gets stuck.
        return {"changes": visible, "position": rows[-1]["seq"] if rows else after}

    def save_profile(self, asset_id: str, result: dict[str, Any]) -> None:
        self._db.run("INSERT OR REPLACE INTO profiles VALUES (?,?,?)", asset_id, json.dumps(result), now())
