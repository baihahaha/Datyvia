"""Assembles the platform from its parts."""

from __future__ import annotations

import os
import secrets
from pathlib import Path

from ..catalog.service import Catalog
from ..connector.executor import Connector
from ..connector.registry import PluginRegistry
from ..core.models import Limits
from .audit import Audit
from .db import Database
from .identity import Identity
from .secrets import SecretStore


class Runtime:
    def __init__(self, home: Path, env_file: Path | None = None, registry: PluginRegistry | None = None,
                 limits: Limits | None = None, record_query_text: bool = True):
        home.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.db = Database(home / "catalog.db")
        self.identity = Identity(self.db)
        self.audit = Audit(self.db)
        # Called later, when the Connector exists. The Catalog cannot see secrets itself.
        self.catalog = Catalog(self.db, lambda source: self.connector.connections.is_ready(source),
                               lambda source, asset: self.connector.can_profile(source, asset))
        self.connector = Connector(self.catalog, registry or PluginRegistry(), SecretStore(env_file), self.audit,
                                   _signing_key(home / "signing.key"), limits, record_query_text)

    @classmethod
    def default(cls) -> "Runtime":
        """Settings come from the environment, with defaults for local use."""
        return cls(Path(os.environ.get("DATYVIA_HOME", ".datyvia")),
                   Path(os.environ.get("DATYVIA_ENV_FILE", ".env")),
                   limits=Limits(max_download_bytes=_download_limit()),
                   record_query_text=os.environ.get("DATYVIA_AUDIT_QUERY_TEXT", "1") != "0")

    def close(self) -> None:
        self.connector.connections.close()
        self.db.close()


def _download_limit() -> int:
    text = os.environ.get("DATYVIA_MAX_DOWNLOAD_MB", "25")
    if not text.isdecimal() or not 1 <= int(text) <= 100:
        raise SystemExit("DATYVIA_MAX_DOWNLOAD_MB must be a whole number from 1 to 100")
    return int(text) * 1024 * 1024


def _signing_key(path: Path) -> bytes:
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return path.read_bytes()
    with os.fdopen(fd, "wb") as f:
        key = secrets.token_bytes(32)
        f.write(key)
    return key
