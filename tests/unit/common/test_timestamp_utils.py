"""This module contains unit tests for the module `timestamp_utils`."""

import datetime

import pytest

from sharkninja.common import timestamp_utils


def test_date_range_single_day() -> None:
    """Tests `DateRange` when the start and end dates are the same."""
    date_range = timestamp_utils.DateRange("2024-03-15", "2024-03-15")

    assert date_range.start_str == "2024-03-15"
    assert date_range.end_str == "2024-03-15"
    assert date_range.dates == ["2024-03-15"]
    assert str(date_range) == "DateRange(start='2024-03-15', end='2024-03-15')"


def test_date_range_multiple_days() -> None:
    """Tests `DateRange` over multiple days across months."""
    date_range = timestamp_utils.DateRange("2024-02-28", "2024-03-02")

    assert date_range.dates == [
        "2024-02-28",
        "2024-02-29",
        "2024-03-01",
        "2024-03-02",
    ]
    assert str(date_range) == "DateRange(start='2024-02-28', end='2024-03-02')"


def test_hourly_partition_key_to_zulu_timestamp() -> None:
    """Tests `hourly_partition_key_to_zulu_timestamp`."""
    result = timestamp_utils.hourly_partition_key_to_zulu_timestamp(
        "2025-06-20-16:00"
    )
    assert result == "2025-06-20T16:00:00Z"


def test_zulu_timestamp_to_hourly_partition_key() -> None:
    """Tests `zulu_timestamp_to_hourly_partition_key`."""
    result = timestamp_utils.zulu_timestamp_to_hourly_partition_key(
        "2025-06-24T09:00:00Z"
    )
    assert result == "2025-06-24-09:00"


def test_hourly_partition_key_to_datetime() -> None:
    """Tests `hourly_partition_key_to_datetime`."""
    dt = timestamp_utils.hourly_partition_key_to_datetime("2025-06-20-16:00")
    assert dt == datetime.datetime(
        2025, 6, 20, 16, 0, tzinfo=datetime.timezone.utc
    )


def test_datetime_to_zulu_timestamp_naive() -> None:
    """Tests `datetime_to_zulu_timestamp` without a time zone specified."""
    dt = datetime.datetime(2025, 5, 5, 12, 0)
    assert (
        timestamp_utils.datetime_to_zulu_timestamp(dt)
        == "2025-05-05T12:00:00Z"
    )


def test_datetime_to_zulu_timestamp_timezone_aware() -> None:
    """Tests `datetime_to_zulu_timestamp` with the time zone set as UTC."""
    dt = datetime.datetime(2025, 6, 20, 16, 0, tzinfo=datetime.timezone.utc)
    assert (
        timestamp_utils.datetime_to_zulu_timestamp(dt)
        == "2025-06-20T16:00:00Z"
    )


def test_datetime_to_zulu_timestamp_wrong_timezone() -> None:
    """Tests `datetime_to_zulu_timestamp` with the time zone set as UTC+2."""
    tz = datetime.timezone(datetime.timedelta(hours=2))
    dt = datetime.datetime(2025, 6, 23, 21, 0, tzinfo=tz)
    with pytest.raises(ValueError):
        timestamp_utils.datetime_to_zulu_timestamp(dt)
