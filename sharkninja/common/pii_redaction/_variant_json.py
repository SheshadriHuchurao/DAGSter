"""Lossless JSON codec for VARIANT values.

A number keeps every digit that Snowflake stored.
"""

from __future__ import annotations

import decimal
import json
import math
from typing import Any


def loads(value: str) -> Any:
    """Parsed JSON with floats as Decimal so ``dumps`` re-emits them exactly."""
    return json.loads(value, parse_float=decimal.Decimal)


def loads_strict(value: str) -> Any:
    """``loads`` for JSON text inside a field; raises on a value it can change.

    A repeated key can hide PII, and ``dumps`` writes NaN or Infinity as null.
    """
    return json.loads(
        value,
        parse_float=decimal.Decimal,
        parse_constant=_reject_constant,
        object_pairs_hook=_unique_keys,
    )


def dumps(obj: Any, ensure_ascii: bool = True) -> str:
    """Compact JSON for ``obj`` without numeric drift."""
    if obj is None or isinstance(obj, bool):
        # JSON literals; bool checked before int (bool is an int subclass).
        return {None: "null", True: "true", False: "false"}[obj]
    if isinstance(obj, str):
        return json.dumps(obj, ensure_ascii=ensure_ascii)
    if isinstance(obj, (int, decimal.Decimal)):
        # int and Decimal both serialize losslessly via str().
        return str(obj)
    if isinstance(obj, float):
        # JSON has no NaN/Infinity; PARSE_JSON would reject them.
        return repr(obj) if math.isfinite(obj) else "null"
    if isinstance(obj, list):
        return "[" + ",".join(dumps(v, ensure_ascii) for v in obj) + "]"
    if isinstance(obj, dict):
        return (
            "{"
            + ",".join(
                f"{dumps(str(k), ensure_ascii)}:{dumps(v, ensure_ascii)}"
                for k, v in obj.items()
            )
            + "}"
        )
    raise TypeError(f"Unserializable VARIANT value: {type(obj)!r}")


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """The object for ``pairs``; raises if a key occurs more than once."""
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"repeated JSON key {key!r}")
        obj[key] = value
    return obj


def _reject_constant(name: str) -> Any:
    """Raises for NaN, Infinity, and -Infinity."""
    raise ValueError(f"non-finite JSON number {name}")
