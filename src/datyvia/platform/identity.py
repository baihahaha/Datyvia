"""Callers and API tokens.

The prototype issues its own tokens. The architecture calls for an external
identity provider, which would replace `authenticate` only.
"""

from __future__ import annotations

import hashlib
import secrets
from dataclasses import dataclass
from typing import Any

from ..core.errors import InvalidRequest, NotFound, Unauthenticated
from .db import Database


@dataclass(frozen=True)
class Caller:
    id: str
    name: str
    is_admin: bool
    group_ids: tuple[str, ...] = ()
    # Recorded in the audit trail only. It is not verified, so it grants nothing.
    on_behalf_of: str | None = None

    @property
    def principal_ids(self) -> tuple[str, ...]:
        return (self.id, *self.group_ids)


def _hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


class Identity:
    def __init__(self, db: Database):
        self._db = db

    def create(self, name: str, kind: str = "service", is_admin: bool = False) -> tuple[str, str | None]:
        """Return the new ID and its token. Groups have no token."""
        if kind not in ("user", "service", "group"):
            raise InvalidRequest("kind must be user, service or group")
        if self._db.one("SELECT 1 FROM principals WHERE name=?", name):
            raise InvalidRequest(f"principal '{name}' already exists")
        pid = "prn_" + secrets.token_hex(6)
        token = None if kind == "group" else "dty_" + secrets.token_urlsafe(32)
        self._db.run(
            "INSERT INTO principals VALUES (?,?,?,?,?)",
            pid, name, kind, int(is_admin), _hash(token) if token else None,
        )
        return pid, token

    def rotate(self, name: str) -> str:
        token = "dty_" + secrets.token_urlsafe(32)
        if not self._db.run(
            "UPDATE principals SET token_hash=? WHERE name=? AND kind<>'group'", _hash(token), name
        ):
            raise NotFound(f"no user or service named '{name}'")
        return token

    def add_member(self, group_id: str, member_id: str) -> None:
        group = self._db.one("SELECT kind FROM principals WHERE id=?", group_id)
        member = self._db.one("SELECT kind FROM principals WHERE id=?", member_id)
        if not group or group["kind"] != "group" or not member or member["kind"] == "group":
            raise InvalidRequest("a user or service can be added to a group; nested groups are not supported")
        self._db.run("INSERT OR IGNORE INTO memberships VALUES (?,?)", group_id, member_id)

    def list(self) -> list[dict[str, Any]]:
        rows = self._db.all("SELECT id, name, kind, is_admin FROM principals ORDER BY name")
        return [{**dict(r), "is_admin": bool(r["is_admin"])} for r in rows]

    def authenticate(self, token: str | None, on_behalf_of: str | None = None) -> Caller:
        row = token and self._db.one("SELECT * FROM principals WHERE token_hash=?", _hash(token))
        if not row:
            raise Unauthenticated("missing or invalid token")
        groups = self._db.all("SELECT group_id FROM memberships WHERE member_id=?", row["id"])
        return Caller(row["id"], row["name"], bool(row["is_admin"]),
                      tuple(g["group_id"] for g in groups), on_behalf_of)
