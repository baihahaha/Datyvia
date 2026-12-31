"""Secret references. Configuration stores `env:NAME`, never the value."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import dotenv_values

from ..core.errors import InvalidRequest, SourceUnavailable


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
        if value is None and self._env_file:
            try:
                value = dotenv_values(self._env_file, interpolate=False).get(name)
            except (OSError, ValueError):  # no access, or not UTF-8. The cause could show what the file holds.
                raise _unavailable("the file with the secrets cannot be read") from None
        if not value:
            raise _unavailable(f"secret {ref} is not set")
        return value


def _unavailable(message: str) -> SourceUnavailable:
    """An administrator must repair this. The caller's request was fine."""
    return SourceUnavailable(message, details={"reason": "secret_unavailable"})
