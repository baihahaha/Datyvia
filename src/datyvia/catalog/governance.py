"""Grants, sensitivity and permission decisions (architecture section 4.4)."""

from __future__ import annotations

import json
import secrets
from typing import Any

from ..core.errors import InvalidRequest, NotFound, PermissionDenied, StaleMetadata
from ..platform.db import Database
from ..platform.identity import Caller

PRIVILEGES = ("BROWSE", "READ", "NATIVE_QUERY", "MANAGE")


class Governance:
    def __init__(self, db: Database):
        self._db = db

    # --- decisions ---

    def _chain(self, target_id: str) -> list[str]:
        """The target, its containers, then its source. Empty if unknown."""
        chain: list[str] = []
        current: str | None = target_id
        while current and current.startswith("ast_"):
            row = self._db.one("SELECT parent_id, source_id FROM assets WHERE id=?", current)
            if not row:
                return []
            chain.append(current)
            current = row["parent_id"] or row["source_id"]
        if not current or not self._db.one("SELECT 1 FROM sources WHERE id=?", current):
            return []
        return [*chain, current]

    def _held(self, caller: Caller, targets: list[str]) -> set[tuple[str, str]]:
        if not targets:
            return set()
        p = ",".join("?" * len(caller.principal_ids))
        t = ",".join("?" * len(targets))
        rows = self._db.all(
            f"SELECT target_id, privilege FROM grants WHERE principal_id IN ({p}) AND target_id IN ({t})",
            *caller.principal_ids, *targets)
        return {(r["target_id"], r["privilege"]) for r in rows}

    def allows(self, caller: Caller, privilege: str, target_id: str) -> bool:
        chain = self._chain(target_id)
        if not chain:
            return False
        # Administrators run the platform. Reading data still needs a grant,
        # so that even their access is explicit and visible.
        if caller.is_admin and privilege in ("BROWSE", "MANAGE"):
            return True
        held = self._held(caller, chain)
        if privilege == "BROWSE":
            return bool(held)  # every privilege implies BROWSE
        if privilege == "READ" and self.is_sensitive(target_id):
            return (target_id, "READ") in held and not self.own_review(target_id)\
                and not self.upstream_reviews(target_id)
        return any(priv == privilege for _, priv in held)

    def require(self, caller: Caller, privilege: str, target_id: str) -> None:
        if not self.allows(caller, "BROWSE", target_id):
            raise NotFound(f"{target_id} was not found")
        if not self.allows(caller, privilege, target_id):
            hint = ""
            if privilege == "READ" and self.own_review(target_id):
                hint = " This sensitive asset changed, so reading is paused until someone with MANAGE approves it."
            elif privilege == "READ" and self.upstream_reviews(target_id):
                hint = (" It draws on a sensitive asset that changed, so reading is paused until someone with"
                        " MANAGE approves that asset.")
            elif privilege == "READ" and self.is_sensitive(target_id):
                hint = " This asset is sensitive, so it needs a READ grant on the asset itself."
            raise PermissionDenied(f"{privilege} on {target_id} is required.{hint}")

    def is_sensitive(self, asset_id: str) -> bool:
        """Marked itself, inside a marked container, or a view over such an asset.

        Views count because an inherited grant could otherwise read a sensitive
        table through a view that nobody has marked.
        """
        seen: set[str] = set()
        todo = [asset_id]
        while todo:
            current = todo.pop()
            if current in seen or not current.startswith("ast_"):
                continue
            seen.add(current)
            row = self._db.one("SELECT sensitive, sensitive_fields FROM curated WHERE asset_id=?", current)
            if row and (row["sensitive"] or row["sensitive_fields"] != "[]"):
                return True
            parent = self._db.one("SELECT parent_id FROM assets WHERE id=?", current)
            if parent and parent["parent_id"]:
                todo.append(parent["parent_id"])
            todo += self._drawn_from(current)
        return False

    def marked_below(self, asset_id: str, container_id: str) -> bool:
        """Whether the asset, or anything between it and the container, is marked sensitive."""
        current: str | None = asset_id
        while current and current != container_id:
            mark = self.curated(current)
            if mark["sensitive"] or mark["sensitive_fields"]:
                return True
            row = self._db.one("SELECT parent_id FROM assets WHERE id=?", current)
            current = row["parent_id"] if row else None
        return False

    def _drawn_from(self, asset_id: str) -> list[str]:
        """Assets whose data a view shows, as read from its definition. Reported
        lineage does not count, because it describes copies made in the past."""
        return [r["upstream"] for r in self._db.all(
            "SELECT upstream FROM lineage WHERE downstream=? AND origin='extracted'", asset_id)]

    def upstream_reviews(self, asset_id: str) -> list[str]:
        """Assets awaiting approval whose data this one shows. A view does not
        change when its table does, yet it exposes the same new data."""
        seen, todo, waiting = {asset_id}, self._drawn_from(asset_id), []
        while todo:
            current = todo.pop()
            if current not in seen:
                seen.add(current)
                todo += self._drawn_from(current)
                if self.own_review(current):
                    waiting.append(current)
        return waiting

    def own_review(self, asset_id: str) -> list[str]:
        """Why reading a sensitive asset is paused. Empty when it is not."""
        row = self._db.one("SELECT review FROM assets WHERE id=?", asset_id)
        return json.loads(row["review"]) if row and row["review"] and self.is_sensitive(asset_id) else []

    def approve(self, caller: Caller, asset_id: str, generation: int, schema_version: int,
                review_id: str | None) -> None:
        """Resume reading with the existing grants. The caller names the version and
        the review they saw, so a change that arrives meanwhile is not approved
        unseen. The version is not enough: a view can start to show other
        sensitive data without changing itself."""
        self.require(caller, "MANAGE", asset_id)
        if not asset_id.startswith("ast_"):
            raise InvalidRequest("only an asset can be approved")
        if not self._db.run("UPDATE assets SET review=NULL,review_id=NULL WHERE id=? AND generation=?"
                            " AND schema_version=? AND review_id IS ?",
                            asset_id, generation, schema_version, review_id):
            raise StaleMetadata("the asset has changed since you reviewed it; look at it again")

    # --- grants ---

    def grant(self, caller: Caller, principal_id: str, privilege: str, target_id: str) -> str:
        self.require(caller, "MANAGE", target_id)
        if privilege not in PRIVILEGES:
            raise InvalidRequest(f"privilege must be one of {', '.join(PRIVILEGES)}")
        if privilege == "NATIVE_QUERY" and not target_id.startswith("src_"):
            raise InvalidRequest("NATIVE_QUERY can only be granted on a whole source")
        if not self._db.one("SELECT 1 FROM principals WHERE id=?", principal_id):
            raise InvalidRequest("unknown principal")
        self._db.run("INSERT OR IGNORE INTO grants VALUES (?,?,?,?)",
                     "grt_" + secrets.token_hex(6), principal_id, privilege, target_id)
        return self._db.one("SELECT id FROM grants WHERE principal_id=? AND privilege=? AND target_id=?",
                            principal_id, privilege, target_id)["id"]

    def revoke(self, caller: Caller, grant_id: str) -> str:
        row = self._db.one("SELECT target_id FROM grants WHERE id=?", grant_id)
        if not row or not self.allows(caller, "MANAGE", row["target_id"]):
            raise NotFound("grant was not found")
        self._db.run("DELETE FROM grants WHERE id=?", grant_id)
        return row["target_id"]

    def grants_on(self, caller: Caller, target_id: str) -> list[dict[str, Any]]:
        """Grants that affect a target, including inherited ones."""
        self.require(caller, "MANAGE", target_id)
        result = []
        for target in self._chain(target_id):
            for r in self._db.all(
                    "SELECT g.id, g.privilege, g.target_id, g.principal_id, p.name AS principal"
                    " FROM grants g JOIN principals p ON p.id=g.principal_id WHERE g.target_id=?", target):
                result.append({**dict(r), "inherited": target != target_id})
        return result

    # --- curated metadata ---

    def curated(self, asset_id: str) -> dict[str, Any]:
        r = self._db.one("SELECT * FROM curated WHERE asset_id=?", asset_id)
        return {
            "description": r["description"] if r else None,
            "owner": r["owner"] if r else None,
            "tags": json.loads(r["tags"]) if r else [],
            "sensitive": bool(r["sensitive"]) if r else False,
            "sensitive_fields": json.loads(r["sensitive_fields"]) if r else [],
        }

    def update_curated(self, caller: Caller, asset_id: str, changes: dict[str, Any]) -> dict[str, Any]:
        self.require(caller, "MANAGE", asset_id)
        with self._db.transaction():
            new = {**self.curated(asset_id), **changes}
            self._db.run(
                "INSERT OR REPLACE INTO curated VALUES (?,?,?,?,?,?)", asset_id, new["description"],
                new["owner"], json.dumps(new["tags"]), int(new["sensitive"]), json.dumps(new["sensitive_fields"]))
        return new
