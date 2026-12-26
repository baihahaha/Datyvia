"""Lossless JSON encoding of source values."""

from __future__ import annotations

import base64
import datetime as dt
import math
from decimal import Decimal
from typing import Any

SAFE_INT = 2**53 - 1
FLOATING = {"float64", "json", "vector"}


def encode(value: Any, type_: str = "other") -> Any:
    """64-bit integers and decimals become strings, so no client rounds them."""
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return str(value) if type_ == "int64" or abs(value) > SAFE_INT else value
    if isinstance(value, Decimal):
        return encode(float(value), type_) if type_ in FLOATING else str(value)
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode()
    if isinstance(value, dict):
        return {str(k): encode(v, "json" if type_ == "json" else "other") for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [encode(v, type_ if type_ in FLOATING else "other") for v in value]
    return str(value)
