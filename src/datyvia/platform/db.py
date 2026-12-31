"""Local SQLite storage for the catalog, audit trail and identities."""

from __future__ import annotations

import datetime as dt
import sqlite3
import threading
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Any, Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS principals (
  id TEXT PRIMARY KEY, name TEXT UNIQUE NOT NULL, kind TEXT NOT NULL,
  is_admin INTEGER NOT NULL DEFAULT 0, token_hash TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS memberships (
  group_id TEXT NOT NULL REFERENCES principals(id) ON DELETE CASCADE,
  member_id TEXT NOT NULL REFERENCES principals(id) ON DELETE CASCADE,
  PRIMARY KEY (group_id, member_id));

CREATE TABLE IF NOT EXISTS sources (
  id TEXT PRIMARY KEY, name TEXT UNIQUE NOT NULL, plugin TEXT NOT NULL,
  config TEXT NOT NULL, secret_refs TEXT NOT NULL, lineage_namespace TEXT,
  scan_interval_hours INTEGER, last_scan_at TEXT, last_scan_status TEXT,
  last_scan_error TEXT);
CREATE TABLE IF NOT EXISTS assets (
  id TEXT PRIMARY KEY,
  source_id TEXT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
  parent_id TEXT, kind TEXT NOT NULL, name TEXT NOT NULL, path TEXT NOT NULL,
  native_id TEXT, facets TEXT NOT NULL, native_properties TEXT NOT NULL,
  status TEXT NOT NULL, first_seen_at TEXT NOT NULL, last_seen_at TEXT NOT NULL,
  UNIQUE (source_id, path));
CREATE INDEX IF NOT EXISTS assets_parent ON assets(parent_id);
CREATE TABLE IF NOT EXISTS curated (
  asset_id TEXT PRIMARY KEY REFERENCES assets(id) ON DELETE CASCADE,
  description TEXT, owner TEXT, tags TEXT NOT NULL DEFAULT '[]',
  sensitive INTEGER NOT NULL DEFAULT 0, sensitive_fields TEXT NOT NULL DEFAULT '[]');
CREATE TABLE IF NOT EXISTS profiles (
  asset_id TEXT PRIMARY KEY REFERENCES assets(id) ON DELETE CASCADE,
  result TEXT NOT NULL, profiled_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS schema_versions (
  asset_id TEXT NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
  version INTEGER NOT NULL, structure TEXT NOT NULL, observed_at TEXT NOT NULL,
  PRIMARY KEY (asset_id, version));
CREATE TABLE IF NOT EXISTS changes (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, asset_id TEXT NOT NULL,
  source_id TEXT NOT NULL, type TEXT NOT NULL, detail TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS grants (
  id TEXT PRIMARY KEY, principal_id TEXT NOT NULL REFERENCES principals(id) ON DELETE CASCADE,
  privilege TEXT NOT NULL, target_id TEXT NOT NULL,
  UNIQUE (principal_id, privilege, target_id));
CREATE TABLE IF NOT EXISTS lineage (
  upstream TEXT NOT NULL, downstream TEXT NOT NULL, origin TEXT NOT NULL,
  process TEXT NOT NULL DEFAULT '', confirmed_at TEXT NOT NULL,
  PRIMARY KEY (upstream, downstream, origin, process));

CREATE TABLE IF NOT EXISTS audit (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, request_id TEXT NOT NULL,
  phase TEXT NOT NULL, principal TEXT NOT NULL, on_behalf_of TEXT,
  operation TEXT NOT NULL, target_id TEXT, target_name TEXT, detail TEXT NOT NULL);
"""


# Applied in order to any catalog, new or existing. Append only.
MIGRATIONS = [
    [
        # Lifecycle: which physical asset this is, and which structure it has.
        "ALTER TABLE assets ADD COLUMN generation INTEGER NOT NULL DEFAULT 1",
        "ALTER TABLE assets ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 1",
        "UPDATE assets SET schema_version = COALESCE("
        "(SELECT MAX(version) FROM schema_versions v WHERE v.asset_id = assets.id), 1)",
        # Why an owner must approve the asset again, as a JSON list. NULL when settled.
        "ALTER TABLE assets ADD COLUMN review TEXT",
        # Profiles saved before this have no known version, so 0 never matches.
        "ALTER TABLE profiles ADD COLUMN generation INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE profiles ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 0",
        # Scan order, so a slow old scan cannot overwrite a newer one.
        "ALTER TABLE sources ADD COLUMN scans_started INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE sources ADD COLUMN scan_applied INTEGER NOT NULL DEFAULT 0",
    ],
    [
        # Which settings and secrets the last applied scan used, and which place
        # they led to. Both are keyed hashes. NULL means unknown, so a scan is needed.
        "ALTER TABLE sources ADD COLUMN connection TEXT",
        "ALTER TABLE sources ADD COLUMN target TEXT",
        # Names one pending review, so that an approval cannot settle a later one.
        "ALTER TABLE assets ADD COLUMN review_id TEXT",
        "UPDATE assets SET review_id='rev_' || lower(hex(randomblob(6))) WHERE review IS NOT NULL",
    ],
    [
        # Which connection a profile was made through. NULL means unknown, so it is never shown.
        "ALTER TABLE profiles ADD COLUMN connection TEXT",
    ],
]


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds")


class Database:
    def __init__(self, path: Path | str):
        self._conn = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        self._depth = 0
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(SCHEMA)
        with self.transaction():  # read the version inside, in case two processes start together
            version = self.one("PRAGMA user_version")[0]
            for statements in MIGRATIONS[version:]:
                for statement in statements:
                    self.run(statement)
            self.run(f"PRAGMA user_version = {len(MIGRATIONS)}")

    def all(self, sql: str, *args: Any) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(sql, args).fetchall()

    def one(self, sql: str, *args: Any) -> sqlite3.Row | None:
        with self._lock:
            return self._conn.execute(sql, args).fetchone()

    def run(self, sql: str, *args: Any) -> int:
        with self._lock:
            return self._conn.execute(sql, args).rowcount

    def snapshot(self) -> AbstractContextManager[None]:
        """Several reads that must agree with each other. Keep it short, never
        contact a source inside it, and do not write."""
        return self.transaction("BEGIN")

    @contextmanager
    def transaction(self, begin: str = "BEGIN IMMEDIATE") -> Iterator[None]:
        with self._lock:
            if self._depth:  # already inside one
                yield
                return
            self._depth = 1
            self._conn.execute(begin)
            try:
                yield
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            finally:
                self._depth = 0

    def close(self) -> None:
        with self._lock:
            self._conn.close()
