"""Shared download-window helpers for the dated analytics endpoints.

Two shapes of download exist. Some endpoints report a window's metrics with
no per-record date, so they must be walked a day at a time and the day
stamped on afterwards (:func:`prepare_daily_window`). Others answer a range
with one interval per day, each carrying its own dates, so one request is
enough (:func:`validate_lookback` plus :func:`prepare_output_dir`).

Both share the same preamble -- reject an unusable lookback and clear the
output directory -- which lives here so the per-endpoint helpers hold only
what actually differs between them.
"""

from __future__ import annotations

import datetime
import pathlib

from . import utils


def validate_lookback(lookback_days: int, *, max_days: int) -> None:
    """Rejects a lookback the endpoint cannot serve, before any request.

    *max_days* is the endpoint's rolling history floor, which differs per
    endpoint. A lookback outside ``1..max_days`` raises rather than running:
    zero or negative would download nothing and still report success, and
    beyond the floor the request is rejected as out of range.
    """

    if not 1 <= lookback_days <= max_days:
        raise ValueError(
            f"lookback_days must be between 1 and {max_days}, got "
            f"{lookback_days}. Zero or negative would download nothing and "
            "still report success; beyond the maximum every extra day is "
            "rejected by the API as out of range."
        )


def prepare_output_dir(local_dir: str) -> pathlib.Path:
    """The download directory, created and emptied of stale JSON.

    Clearing matters because the S3 upload mirrors this directory and the
    Snowflake stage must hold only the current window.
    """

    output_dir = pathlib.Path(local_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    utils.clear_json_files(output_dir)
    return output_dir


def window_end() -> datetime.date:
    """The exclusive upper bound of a download window: today in UTC.

    Windows therefore end with yesterday. The APIs read these dates in the
    shop's registered timezone, which is a TikTok-side attribute this
    codebase does not hold, so an off-schedule run can still catch a partial
    local day; the next run replaces it.
    """

    return datetime.datetime.now(datetime.timezone.utc).date()


def prepare_daily_window(
    local_dir: str,
    *,
    lookback_days: int,
    max_days: int,
) -> tuple[pathlib.Path, list[datetime.date]]:
    """The cleared output directory and the days to fetch, oldest first.

    For endpoints that must be walked a day at a time because their records
    carry no date of their own.
    """

    validate_lookback(lookback_days, max_days=max_days)
    output_dir = prepare_output_dir(local_dir)
    today = window_end()
    days = [
        today - datetime.timedelta(days=offset)
        for offset in range(lookback_days, 0, -1)
    ]
    return output_dir, days
