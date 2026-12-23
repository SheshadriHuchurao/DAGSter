"""Unit tests for New Horizon date helpers."""

import pytest

from sharkninja.apac_supply_chain.resources.new_horizon_dates import (
    normalize_allowed_weekday_values,
    parse_allowed_weekdays,
    parse_history_start_date,
)


def test_parse_history_start_date_blank_returns_none() -> None:
    """Blank history_start_date values should resolve to None."""
    assert parse_history_start_date("   ") is None


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        ([0, 1, 1, 6], [0, 1, 6]),
        (("0", "2", "6"), [0, 2, 6]),
        ("0, 2, 6", [0, 2, 6]),
        (None, None),
        ("", None),
    ],
)
def test_normalize_allowed_weekday_values(raw_value, expected) -> None:
    """Normalize weekday allowlist inputs into sorted unique integers."""
    assert normalize_allowed_weekday_values(raw_value) == expected


def test_parse_allowed_weekdays_returns_set() -> None:
    """Parse allowed weekdays into a set for downstream filtering."""
    assert parse_allowed_weekdays([0, 6]) == {0, 6}


def test_parse_allowed_weekdays_rejects_non_integer_value() -> None:
    """Reject non-integer weekday values with a clear TypeError."""
    with pytest.raises(
        TypeError, match="history_and_incremental_allowed_weekdays"
    ):
        normalize_allowed_weekday_values([0, "mon"])
