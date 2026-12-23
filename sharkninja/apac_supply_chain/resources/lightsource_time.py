"""Timestamp parsing helpers for LightSource integrations."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional


def parse_lightsource_timestamp(value: Any) -> Optional[datetime]:
    """Parse LightSource timestamp values to UTC-aware datetimes."""
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    text = str(value).strip()
    if not text:
        return None
    parsed = _parse_timestamp_text(text)
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _parse_timestamp_text(text: str) -> Optional[datetime]:
    """Parse string timestamp forms returned by LightSource."""
    if text.isdigit():
        try:
            return datetime.fromtimestamp(int(text) / 1000, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
