"""Date parsing helpers shared by New Horizon pipeline stages."""

from datetime import date, datetime
from typing import Any


def parse_history_start_date(raw_value: Any) -> date | None:
    """Parse history_start_date from config into a date or None."""

    if raw_value is None:
        return None
    if isinstance(raw_value, datetime):
        return raw_value.date()
    if isinstance(raw_value, date):
        return raw_value
    if isinstance(raw_value, str):
        raw_value = raw_value.strip()
        if not raw_value:
            return None
        return datetime.strptime(raw_value, "%Y-%m-%d").date()
    raise TypeError(
        "history_start_date must be a date, datetime, YYYY-MM-DD string, or blank"
    )


def normalize_allowed_weekday_values(raw_value: Any) -> list[int] | None:
    """Return sorted weekday values (Monday=0..Sunday=6) or None."""

    if raw_value is None:
        return None
    if isinstance(raw_value, str):
        stripped = raw_value.strip()
        if not stripped:
            return None
        values: list[Any] = [part.strip() for part in stripped.split(",")]
    elif isinstance(raw_value, (list, tuple, set)):
        values = list(raw_value)
    else:
        return None

    parsed: list[int] = []
    for value in values:
        if value in ("", None):
            continue
        try:
            weekday = int(value)
        except (TypeError, ValueError) as exc:
            raise TypeError(
                "history_and_incremental_allowed_weekdays must contain integers "
                "in the range 0..6, either as a list/tuple/set or a "
                "comma-separated string"
            ) from exc
        if 0 <= weekday <= 6:
            parsed.append(weekday)

    if not parsed:
        return None
    return sorted(set(parsed))


def parse_allowed_weekdays(raw_value: Any) -> set[int] | None:
    """Parse optional weekday allowlist where Monday=0..Sunday=6."""
    normalized = normalize_allowed_weekday_values(raw_value)
    if normalized is None:
        return None
    return set(normalized)
