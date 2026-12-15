"""Turning Python values into the JSON the library takes, and back.

JSON has no byte strings and no NaN or infinity, so the C ABI writes them as
``{"$bytes": "<hex>"}`` and ``{"$float": "nan" | "inf" | "-inf"}``. This module
hides that: you store ``bytes`` and ``float("nan")`` and get them back.
"""

from __future__ import annotations

import json
import math
from typing import Any, Dict, List, Union

from .errors import InvalidInputError

#: What a record, payload or query parameter may be.
Value = Union[None, bool, int, float, str, bytes, List[Any], Dict[str, Any]]

_INT_MIN, _INT_MAX = -(2**63), 2**63 - 1


def _to_wire(value: Any, depth: int = 0) -> Any:
    if depth > 64:
        raise InvalidInputError("value is nested too deeply (more than 64 levels)")
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        if not _INT_MIN <= value <= _INT_MAX:
            raise InvalidInputError(f"integer {value} does not fit in 64 bits (signed)")
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return {"$float": "nan"}
        if math.isinf(value):
            return {"$float": "inf" if value > 0 else "-inf"}
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"$bytes": bytes(value).hex()}
    if isinstance(value, (list, tuple)):
        return [_to_wire(item, depth + 1) for item in value]
    if isinstance(value, dict):
        out = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise InvalidInputError(f"map keys must be strings, got {type(key).__name__}")
            out[key] = _to_wire(item, depth + 1)
        return out
    raise InvalidInputError(f"a value of type {type(value).__name__} cannot be stored")


def encode(value: Any) -> str:
    """JSON text for one value."""
    return json.dumps(_to_wire(value), ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _from_wire(obj: Dict[str, Any]) -> Any:
    if len(obj) == 1:
        if "$bytes" in obj and isinstance(obj["$bytes"], str):
            return bytes.fromhex(obj["$bytes"])
        if "$float" in obj and obj["$float"] in ("nan", "inf", "-inf"):
            return float(obj["$float"])
    return obj


def decode(data: bytes) -> Any:
    """Parse JSON returned by the library."""
    return json.loads(data, object_hook=_from_wire)
