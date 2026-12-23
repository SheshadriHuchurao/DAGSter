"""In this module are timestamp utility functions."""

import datetime

_DATE_FORMAT = "%Y-%m-%d"
ZULU_FORMAT = _DATE_FORMAT + "T%H:%M:%SZ"
_HOURLY_PARTITION_FORMAT = _DATE_FORMAT + "-%H:%M"


class DateRange:
    """A date range with a start and end date."""

    def __init__(self, start_str: str, end_str: str) -> None:
        """Initializes a DateRange.

        Args:
            start_str: The start date.
            end_str: The end date.
        """
        self._start_date = _str_to_date(start_str)
        self._end_date = _str_to_date(end_str)
        self._start_str = start_str
        self._end_str = end_str

    def __repr__(self) -> str:
        """Returns a string representation of the `DateRange`."""
        return f"DateRange(start='{self.start_str}', end='{self.end_str}')"

    @property
    def start_str(self) -> str:
        """The start date as a string in the format "YYYY-MM-DD"."""
        return self._start_str

    @property
    def end_str(self) -> str:
        """The end date as a string in the format "YYYY-MM-DD"."""
        return self._end_str

    @property
    def dates(self) -> list[str]:
        """The list of dates in the range as strings in the format "YYYY-MM-DD"."""
        delta = self._end_date - self._start_date
        return [
            (self._start_date + datetime.timedelta(days=i)).strftime(
                _DATE_FORMAT
            )
            for i in range(delta.days + 1)
        ]


def get_current_time_utc() -> datetime.datetime:
    """Returns the current UTC time."""
    return datetime.datetime.now(datetime.timezone.utc)


def hourly_partition_key_to_datetime(
    partition_key: str,
) -> datetime.datetime:
    """Converts a Dagster hourly partition key to a datetime object.

    Args:
        partition_key: The Dagster hourly partition key (e.g., "2025-06-20-16:00").

    Returns:
        A datetime object in UTC.
    """
    date_time = datetime.datetime.strptime(
        partition_key, _HOURLY_PARTITION_FORMAT
    )
    return date_time.replace(tzinfo=datetime.timezone.utc)


def hourly_partition_key_to_zulu_timestamp(
    partition_key: str,
) -> str:
    """Converts a Dagster hourly partition key to a UTC timestamp.

    Args:
        partition_key: The Dagster hourly partition key (e.g., "2025-06-20-16:00").

    Returns:
        A UTC timestamp in the format "YYYY-MM-DDTHH:MM:SSZ".
    """
    date_time = hourly_partition_key_to_datetime(partition_key)
    return date_time.replace(tzinfo=datetime.timezone.utc).strftime(
        ZULU_FORMAT
    )


def zulu_timestamp_to_hourly_partition_key(
    zulu_timestamp: str,
) -> str:
    """Converts a UTC timestamp to a Dagster hourly partition key.

    Args:
        zulu_timestamp: A UTC timestamp in the format "YYYY-MM-DDTHH:MM:SSZ".

    Returns:
        The Dagster hourly partition key (e.g., "2025-06-20-16:00").
    """
    date_time = datetime.datetime.strptime(zulu_timestamp, ZULU_FORMAT)
    return date_time.strftime(_HOURLY_PARTITION_FORMAT)


def datetime_to_zulu_timestamp(
    date_time: datetime.datetime,
) -> str:
    """Converts a datetime object to a UTC timestamp.

    Args:
        date_time: A datetime object.

    Returns:
        A UTC timestamp in the format "YYYY-MM-DDTHH:MM:SSZ".
    """
    if date_time.tzinfo is not None:
        if date_time.tzinfo.utcoffset(date_time) != datetime.timedelta(0):
            raise ValueError("must be in UTC if timezone aware")
    return date_time.replace(tzinfo=datetime.timezone.utc).strftime(
        ZULU_FORMAT
    )


def _str_to_date(date_str: str) -> datetime.date:
    """Converts a date string to a date object.

    Args:
        date_str: A date string in the format "YYYY-MM-DD".

    Returns:
        A date object.
    """
    return datetime.datetime.strptime(date_str, _DATE_FORMAT).date()
