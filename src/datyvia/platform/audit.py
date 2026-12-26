"""Append-only audit trail.

A permitted operation writes `start` before it runs and `outcome` afterwards.
A start with no outcome means something failed midway.
"""

from __future__ import annotations

import json
from typing import Any

from .db import Database, now
from .identity import Caller


class Audit:
    def __init__(self, db: Database):
        self._db = db

    def write(self, phase: str, request_id: str, caller: Caller, operation: str,
              target_id: str | None = None, target_name: str | None = None, **detail: Any) -> None:
        self._db.run(
            "INSERT INTO audit (at,request_id,phase,principal,on_behalf_of,operation,target_id,target_name,detail)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            now(), request_id, phase, caller.name, caller.on_behalf_of, operation,
            target_id, target_name, json.dumps(detail, default=str),
        )

    def list(self, limit: int = 100, before: int | None = None) -> list[dict[str, Any]]:
        rows = self._db.all(
            "SELECT * FROM audit WHERE seq < ? ORDER BY seq DESC LIMIT ?", before or 2**62, limit)
        return [{**dict(r), "detail": json.loads(r["detail"])} for r in rows]
