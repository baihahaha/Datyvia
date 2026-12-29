"""Shared error codes (architecture section 5.5)."""

from __future__ import annotations

from typing import Any


class DatyviaError(Exception):
    code = "SOURCE_ERROR"
    http_status = 502

    def __init__(self, message: str, *, retry_after: int | None = None, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.message = message
        self.retry_after = retry_after
        self.details = details  # for programs, which should not have to parse the message


class InvalidRequest(DatyviaError):
    code, http_status = "INVALID_REQUEST", 400


class Unauthenticated(DatyviaError):
    code, http_status = "UNAUTHENTICATED", 401


class PermissionDenied(DatyviaError):
    code, http_status = "PERMISSION_DENIED", 403


class NotFound(DatyviaError):
    code, http_status = "NOT_FOUND", 404


class UnsupportedCapability(DatyviaError):
    code, http_status = "UNSUPPORTED_CAPABILITY", 422


class StaleMetadata(DatyviaError):
    code, http_status = "STALE_METADATA", 409


class LimitExceeded(DatyviaError):
    code, http_status = "LIMIT_EXCEEDED", 429


class SourceUnavailable(DatyviaError):
    code, http_status = "SOURCE_UNAVAILABLE", 503


class SourceTimeout(DatyviaError):
    code, http_status = "TIMEOUT", 504


class SourceDenied(DatyviaError):
    """Datyvia allowed the request, but the source account may not do it."""

    code, http_status = "SOURCE_DENIED", 502


class SourceError(DatyviaError):
    code, http_status = "SOURCE_ERROR", 502
