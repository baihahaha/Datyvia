"""Secret references. Configuration stores `env:NAME`, never the value."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import dotenv_values

from ..core.errors import InvalidRequest


class SecretStore:
    def __init__(self, env_file: Path | None = None):
        self._env_file = env_file

    @staticmethod
    def validate(ref: str) -> None:
        # The bad value is not echoed: it may be a real secret pasted by mistake.
        if not ref.startswith("env:") or not ref[4:].isidentifier():
            raise InvalidRequest("a secret must be a reference such as env:MY_VARIABLE, not a value")

    def resolve(self, ref: str) -> str:
        self.validate(ref)
        name = ref[4:]
        value = os.environ.get(name)
        if value is None and self._env_file and self._env_file.exists():
            value = dotenv_values(self._env_file, interpolate=False).get(name)
        if not value:
            raise InvalidRequest(f"secret {ref} is not set")
        return value
