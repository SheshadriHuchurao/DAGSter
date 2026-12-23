"""Download helper for the TikTok Shop 202609 shop performance endpoint.

``/analytics/202609/shop/performance`` reports a shop's commercial metrics
over a ``[start_date_ge, end_date_lt)`` window. With ``granularity=1D`` one
request answers the whole window, one interval per day, so history is
fetched in a single call rather than one call per day.

Three endpoint behaviours shape this helper:

* **The floor is hard, not clamped.** A window starting before it rejects
  the *entire* request with :data:`_INVALID_DATE_RANGE_CODE` rather than
  serving what it has, so the lookback is validated before the request is
  built. The boundary rolls and is measured in the shop's timezone, so the
  exact offset it accepts moves by a day; :func:`_fetch_window` retries one
  day later rather than modelling every storefront's clock.
* **A shop younger than the window is clamped server-side** and answers
  ``code=0`` with only the days it has. Asking per-day instead would
  return a zero-filled interval per pre-trading day.
* **Some markets have gaps the endpoint will never fill**, identical for
  every shop in the market, so upstream rather than shop behaviour. They
  are logged and reported as metadata, never treated as an error -- see
  :func:`_missing_days`.

The window is **merged** into Snowflake, not rebuilt: the table outlives
the endpoint's floor, so an ``INSERT OVERWRITE`` would delete every older
row on each run. Snowflake is the system of record beyond that floor, as
it is for the performance funnels.
"""

from __future__ import annotations

import datetime
import json
import pathlib
from typing import Any

import dagster

from .. import constants as tiktok_constants
from . import _daily_window, utils

_URI = (
    "https://open-api.tiktokglobalshop.com/analytics/202609/shop/performance"
)

# Returned when the requested window starts before the endpoint's rolling
# history floor. Unlike a shop-level history shortfall, this rejects the
# whole request, so the lookback is validated up front instead.
_INVALID_DATE_RANGE_CODE = 28001022

_FILE_PREFIX = "shop_performance_202609"

# ``granularity`` is required for a dated series: without it the endpoint
# returns a single interval aggregating the entire range. No ``currency``
# parameter is sent -- the 202609 query-parameter list documents none, and
# every amount in the response carries its own currency code.
_COMMON_QUERY = {"granularity": "1D"}


def download_shop_performance(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    *,
    local_dir: str,
    lookback_days: int,
) -> pathlib.Path:
    """The directory holding one JSON file of the window's daily records.

    The file is a JSON array with one record per day the shop has data for.
    The Snowflake stage loads with ``STRIP_OUTER_ARRAY``, so each record
    becomes one row -- the shop-day grain the table's ``date`` key relies on.
    """

    _daily_window.validate_lookback(
        lookback_days,
        max_days=tiktok_constants.SHOP_PERFORMANCE_HISTORY_DAYS,
    )
    output_dir = _daily_window.prepare_output_dir(local_dir)

    end = _daily_window.window_end()
    start = end - datetime.timedelta(days=lookback_days)
    body = _fetch_window(context, auth, start, end)
    records = _daily_records(body)
    if not records:
        # The merge makes an empty download harmless to existing rows, but
        # it also makes it invisible: no file, an empty stage, a merge that
        # matches nothing, and a green run that changed nothing. Fail so a
        # failed fetch cannot masquerade as a successful no-op.
        raise RuntimeError(
            "Shop performance returned no daily intervals for "
            f"{start.isoformat()} .. {end.isoformat()}. Refusing to write an "
            "empty download, which would merge nothing and still report "
            "success."
        )

    file_path = output_dir / f"{_FILE_PREFIX}_{start}_{end}.json"
    with open(file_path, "w", encoding="utf-8") as json_file:
        json.dump(records, json_file, indent=2)

    days = sorted(r["date"] for r in records)
    context.log.info(
        "Saved %s with %s daily records (%s .. %s)",
        file_path.name,
        len(records),
        days[0],
        days[-1],
    )

    missing = _missing_days(records)
    if missing:
        context.log.warning(
            "The endpoint served no data for %s day(s) inside %s .. %s: %s. "
            "Some markets carry permanent upstream gaps, so this is not an "
            "error: the load merges, so the days that were served are "
            "refreshed and the rest keep the rows they already hold.",
            len(missing),
            days[0],
            days[-1],
            _describe_gaps(missing),
        )
    # ``missing_days`` counts interior holes only, so it stays 0 when the
    # endpoint stops serving *recent* days -- and the merge cannot self-heal
    # a stalled head the way it absorbs an interior gap: the days that stop
    # arriving simply keep the rows they already have. That is the one
    # failure mode this dataset can have while reporting success, which is
    # precisely what ingestion is meant to remove, so it is compared against
    # the endpoint's own statement of the newest day it holds rather than
    # left to a metadata value nothing reads.
    stalled_by = _days_behind_latest_available(body, days[-1])
    if stalled_by:
        context.log.warning(
            "The newest day served is %s, but the endpoint reports data "
            "through %s -- %s day(s) behind. The merge only refreshes the "
            "days it is given, so those days keep whatever rows they "
            "already hold and the table can look current while standing "
            "still.",
            days[-1],
            body.get("latest_available_date"),
            stalled_by,
        )
    context.add_output_metadata(
        {
            "missing_days": len(missing),
            "days_served": len(records),
            "last_served_day": days[-1],
            "days_behind_latest_available": stalled_by,
        }
    )

    if len(records) < lookback_days:
        # Three innocent causes, and the log must not assert any of them: a
        # storefront younger than the window (clamped server-side), the
        # endpoint not yet having yesterday, or an interior gap -- reported
        # separately above.
        context.log.info(
            "The endpoint served %s of the %s days requested (%s .. %s). "
            "Expected when the storefront is younger than the window, when "
            "the newest day is not yet available, or when the market has "
            "gaps.",
            len(records),
            lookback_days,
            days[0],
            days[-1],
        )
    return output_dir


def _fetch_window(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    start: datetime.date,
    end: datetime.date,
) -> dict:
    """The response body for one window, retried once a day narrower.

    The endpoint measures its floor in the shop's own timezone while this
    window is computed in UTC, so the two can disagree by a day around
    midnight -- and a rejection costs the whole run, not one day. Rather
    than model every storefront's timezone, the oldest day is dropped and
    the request retried once.
    """

    try:
        return _request(context, auth, start, end)
    except utils.TikTokAPIError as exc:
        if exc.code != _INVALID_DATE_RANGE_CODE:
            raise
        context.log.warning(
            "The API rejected %s as outside its lookback window (code %s); "
            "retrying from one day later, which resolves a UTC-versus-shop-"
            "timezone boundary.",
            start.isoformat(),
            exc.code,
        )
    return _request(context, auth, start + datetime.timedelta(days=1), end)


def _request(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    start: datetime.date,
    end: datetime.date,
) -> dict:
    """The response body for one ``[start, end)`` window."""

    params = utils.DownloadParams(
        uri=_URI,
        file_prefix=_FILE_PREFIX,
        extra_query={
            **_COMMON_QUERY,
            "shop_cipher": auth.shop_cipher,
            "start_date_ge": start.isoformat(),
            "end_date_lt": end.isoformat(),
        },
    )
    context.log.info(
        "Requesting shop performance for %s .. %s in one request",
        start.isoformat(),
        end.isoformat(),
    )
    payload = utils.fetch_single(context, auth=auth, params=params)
    return payload.get("data") or {}


def _interval_span_days(interval: dict, day: str) -> int:
    """How many days one interval covers.

    ``end_date`` is **exclusive**, like the request's own
    ``[start_date_ge, end_date_lt)`` window: one day arrives as
    ``start_date 2026-03-15``, ``end_date 2026-03-16``, spanning 1 not 0.
    Parsing here fails a malformed date before the download is written.
    """

    end = interval.get("end_date")
    try:
        start_on = datetime.date.fromisoformat(day)
        end_on = datetime.date.fromisoformat(str(end))
    except (TypeError, ValueError) as exc:
        raise RuntimeError(
            f"Shop performance returned an interval dated {day!r} to "
            f"{end!r}, which is not an ISO date pair. The response "
            "shape has changed and the interval cannot be keyed on a "
            "day."
        ) from exc
    return (end_on - start_on).days


def _daily_records(body: dict) -> list[dict[str, Any]]:
    """One record per day, each shaped like a single-day response.

    Each record keeps the response's own envelope-free shape -- ``date``,
    ``latest_available_date`` and a ``performance.intervals`` array holding
    that one day -- so a row is identical whether the window was fetched in
    one request or one day at a time.
    """

    intervals = ((body.get("performance") or {}).get("intervals")) or []
    latest_available = body.get("latest_available_date")
    records: list[dict[str, Any]] = []
    seen: set[str] = set()
    for interval in intervals:
        day = interval.get("start_date")
        if not day:
            # The day is the row key, so an interval without one cannot be
            # stored. Skipping it would drop a day from the window while
            # the run still succeeded, leaving the merge to keep whatever
            # stale row that date already had.
            raise RuntimeError(
                "Shop performance returned an interval with no start_date. "
                "The day is the row key, so the response shape has changed "
                "and the records can no longer be keyed on it."
            )
        if day in seen:
            # This is where the shop-day grain is actually enforced. The load
            # SQL's dedupe would quietly keep an arbitrary one of the two --
            # and its duplicate-key asset check runs *after* that dedupe, so
            # it cannot see the collision. Failing here makes the anomaly
            # visible instead of silently picking a winner.
            raise RuntimeError(
                f"Shop performance returned more than one interval for "
                f"{day}. The table is one row per shop-day, so a repeated "
                "date means the endpoint's response shape changed and the "
                "records can no longer be keyed on the day alone."
            )
        span = _interval_span_days(interval, day)
        if span != 1:
            # Losing ``granularity=1D`` would aggregate the range into one
            # interval that still keys and merges cleanly, writing a
            # multi-day total into a single-day row. The merge guards
            # against losing rows, not against overwriting a right value
            # with a wrong one, so the span is checked here.
            raise RuntimeError(
                f"Shop performance returned an interval spanning {span} "
                f"days from {day}, but the table is one row per "
                "shop-day. The granularity parameter is no longer being "
                "honoured, so the interval cannot be stored as a single "
                "day."
            )
        seen.add(day)
        records.append(
            {
                "date": day,
                "latest_available_date": latest_available,
                "performance": {"intervals": [interval]},
            }
        )
    return records


def _days_behind_latest_available(body: dict, last_served: str) -> int:
    """How far the newest day served trails the newest day the API holds.

    ``latest_available_date`` is the endpoint's own statement of how far its
    data reaches, so it is the only trustworthy reference for a head that has
    stopped advancing -- the window this run asked for cannot be, since it is
    computed from the clock and would flag every shop whose market simply
    settles a day later.

    Zero when the field is absent: it is not always returned, and inferring a
    stall from a missing field would warn on healthy runs. A negative
    difference is also zero, because serving *past* the reported date is the
    lag working in our favour rather than a fault.
    """

    latest = body.get("latest_available_date")
    if not latest:
        return 0
    try:
        reported = datetime.date.fromisoformat(str(latest))
        served = datetime.date.fromisoformat(last_served)
    except ValueError:
        return 0
    return max(0, (reported - served).days)


def _missing_days(records: list[dict[str, Any]]) -> list[datetime.date]:
    """Dates absent from the middle of the run the endpoint served.

    Only interior holes count. A short response is normal at the *edges*:
    a young storefront's missing days are a leading prefix, and
    ``latest_available_date`` lags reality, so yesterday can legitimately
    be absent.

    Interior gaps are permanent in some markets, so they are reported
    rather than raised -- failing on them would break those storefronts'
    nightly runs forever. A merge makes that safe: an omitted date was
    either never served, or served before, in which case the row it holds
    is valid history.
    """

    days = sorted(datetime.date.fromisoformat(r["date"]) for r in records)
    served = set(days)
    missing = []
    day = days[0]
    while day <= days[-1]:
        if day not in served:
            missing.append(day)
        day += datetime.timedelta(days=1)
    return missing


def _describe_gaps(missing: list[datetime.date]) -> str:
    """Consecutive missing dates collapsed into readable runs.

    Requires a non-empty, strictly ascending list -- which is what
    :func:`_missing_days` returns by construction, and the sole call
    site guards on non-empty.
    """

    runs = []
    run_start = previous = missing[0]
    for day in missing[1:]:
        if (day - previous).days == 1:
            previous = day
            continue
        runs.append(_describe_run(run_start, previous))
        run_start = previous = day
    runs.append(_describe_run(run_start, previous))
    return ", ".join(runs)


def _describe_run(start: datetime.date, end: datetime.date) -> str:
    """One run of missing dates as ``start..end (n days)``."""

    length = (end - start).days + 1
    if length == 1:
        return f"{start.isoformat()} (1 day)"
    return f"{start.isoformat()}..{end.isoformat()} ({length} days)"
