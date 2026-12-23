"""Download helper for the TikTok Shop 202407 customer service endpoint.

``/customer_service/202407/performance`` reports a shop's support KPIs over a
``[support_date_ge, support_date_lt)`` window. Unlike shop performance it takes
**no granularity parameter**, so a wider window returns one aggregate rather
than a series -- counts are summed and rates averaged over whatever range is
asked for. The daily grain therefore exists only if each day is requested on
its own, which is what this helper does.

Four endpoint behaviours shape it:

* **No date in the response.** The payload carries the metrics and nothing
  identifying the day they belong to, so the requested day is stamped onto
  each record. Measured: seven single-day requests summed to exactly the same
  session count as one seven-day request, so the days tile the range with no
  gap or overlap and the stamp is sound.
* **A day with no activity omits ``performance`` entirely** rather than
  returning zeros -- a storefront that had not launched yet answers ``code=0``
  with nothing in it. Those days are counted and skipped, not stored, so row
  counts vary with a shop's age exactly as they do for shop performance.
* **The metric set varies by shop.** ``satisfaction_percentage`` was absent on
  five of twelve shops sampled, because its denominator is rated sessions
  only. Records are stored as they arrive and a missing metric is never
  defaulted, so a reader can tell "no data" from "zero".
* **History is a rolling window of roughly 88 days**, far shorter than shop
  performance's 364. Beyond it the request is rejected with
  :data:`_INVALID_TIME_RANGE_CODE`.

The window is **merged** into Snowflake, not rebuilt: the table long outlives
what the endpoint serves, so an ``INSERT OVERWRITE`` would delete every older
row on each run.

Every run re-fetches the whole window because the metrics settle at different
speeds -- session counts immediately, response figures within about a day,
``cs_guided_gmv`` and ``conversion_rate`` only after the seven-day order
attribution closes, and ``satisfaction_percentage`` never fully, since late
ratings keep moving it. A day fetched once is not final. Re-fetching the whole
window also means the first run needs no separate backfill and a missed night
repairs itself.
"""

from __future__ import annotations

import datetime
import json
import pathlib

import dagster

from .. import constants as tiktok_constants
from . import _daily_window, utils

_URI = (
    "https://open-api.tiktokglobalshop.com"
    "/customer_service/202407/performance"
)

# Returned when the requested day falls outside the endpoint's rolling history
# window. Measured on four regions: 88 days back is served, 89 is rejected.
# Skipped rather than fatal, because the boundary moves by a day and losing one
# end of the window is not worth failing the other 86.
_INVALID_TIME_RANGE_CODE = 45101001

_FILE_PREFIX = "customer_service_performance_202407"

# The key the records are merged on. The endpoint names its window bounds
# ``support_date_ge``/``support_date_lt`` but returns no date of its own, so
# this is stamped from the request rather than read from the payload.
_DATE_FIELD = "support_date"


def download_customer_service_performance(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    *,
    local_dir: str,
    lookback_days: int,
) -> pathlib.Path:
    """The directory holding one JSON file of the window's daily records.

    The file is a JSON array with one record per day the shop had support
    activity. The Snowflake stage loads with ``STRIP_OUTER_ARRAY``, so each
    record becomes one row -- the shop-day grain the table's ``support_date``
    key relies on. A shop with no activity on any day of the window writes
    an empty array rather than failing, which loads zero rows and merges
    nothing; only a window the endpoint answered no part of raises.
    """

    output_dir, days = _daily_window.prepare_daily_window(
        local_dir,
        lookback_days=lookback_days,
        max_days=tiktok_constants.CUSTOMER_SERVICE_HISTORY_DAYS,
    )

    records: list[dict] = []
    absent = 0
    skipped = 0
    for day in days:
        performance = _fetch_day(context, auth, day)
        if performance is None:
            skipped += 1
            continue
        if not performance:
            absent += 1
            continue
        records.append({**performance, _DATE_FIELD: day.isoformat()})

    # A day answered without a ``performance`` object and a day refused as
    # outside the rolling history are both recognized outcomes; anything
    # else already propagates from :func:`_fetch_day`. So an empty window is
    # the endpoint's definitive answer for a storefront with no
    # customer-service activity -- not a failed sweep -- as long as at least
    # one day was actually answered. Raising on it would alert forever on
    # the quiet storefronts, and would make the cost of a single boundary
    # day that rolled out of range depend on whether the shop happened to be
    # busy: the same skipped day costs an active shop only a warning. The
    # empty array is still written and still uploaded, so the S3, stage and
    # merge assets run end to end, and ``days_absent``/``days_skipped`` in
    # the metadata keep the no-op visible.
    if not records and not absent:
        # Not one day was answered: every request was refused as out of
        # range, so the window was never seen rather than seen and empty.
        # That is not an answer, it is the absence of one, and a failed
        # sweep would otherwise masquerade as a successful no-op.
        raise RuntimeError(
            f"Customer service performance returned no data for any of the "
            f"{len(days)} days requested ({days[0]} .. {days[-1]}): every "
            f"one of them was rejected as outside the endpoint's history "
            f"window (code {_INVALID_TIME_RANGE_CODE}), so not one was "
            "served. Refusing to write an empty download, which would merge "
            "nothing and still report success."
        )

    file_path = output_dir / f"{_FILE_PREFIX}_{days[0]}_{days[-1]}.json"
    with open(file_path, "w", encoding="utf-8") as json_file:
        json.dump(records, json_file, indent=2)

    served = sorted(record[_DATE_FIELD] for record in records)
    if not records:
        context.log.warning(
            "Saved %s holding an empty array: not one of the %s days "
            "requested (%s .. %s) came back with a performance object, so "
            "this shop had no customer-service activity anywhere in the "
            "part of the window the endpoint answered. The stage loads zero "
            "rows and the merge matches nothing, leaving the table as it "
            "was.",
            file_path.name,
            len(days),
            days[0],
            days[-1],
        )
    else:
        context.log.info(
            "Saved %s with %s daily records (%s .. %s)",
            file_path.name,
            len(records),
            served[0],
            served[-1],
        )
    if absent and records:
        # Expected rather than exceptional: a storefront younger than the
        # window has no support activity before it launched, and a quiet day
        # is reported the same way.
        context.log.info(
            "%s of %s days carried no performance object and were not "
            "stored. Expected either side of a storefront's launch and on "
            "any quiet day since -- the endpoint reports both the same way, "
            "so this is not on its own evidence of missing history.",
            absent,
            len(days),
        )
    if skipped:
        # This one is worth noticing. It means the rolling floor moved under
        # the run rather than the shop simply having no activity.
        context.log.warning(
            "%s of %s days were rejected as outside the endpoint's history "
            "window (code %s). The floor is rolling, so the oldest day of the "
            "window can fall outside it between runs.",
            skipped,
            len(days),
            _INVALID_TIME_RANGE_CODE,
        )
    context.add_output_metadata(
        {
            "days_requested": len(days),
            "days_served": len(records),
            "days_absent": absent,
            "days_skipped": skipped,
            "last_served_day": served[-1] if served else None,
        }
    )
    return output_dir


def _fetch_day(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    day: datetime.date,
) -> dict | None:
    """One day's metrics, ``{}`` when the day has none, ``None`` when skipped.

    The three outcomes are deliberately distinct. An empty mapping means the
    endpoint answered and had nothing for that day, which is ordinary for a
    young storefront. ``None`` means the day fell outside the rolling history
    window. Any other API error is raised, because it is a fault rather than
    a property of the day being asked for.
    """

    try:
        body = _request(context, auth, day)
    except utils.TikTokAPIError as exc:
        if exc.code != _INVALID_TIME_RANGE_CODE:
            raise
        return None
    return body.get("performance") or {}


def _request(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    day: datetime.date,
) -> dict:
    """The response body for a single day.

    ``support_date_lt`` is exclusive, so one day is requested as the half-open
    range from that day to the next. Asking for anything wider returns one
    aggregate over the range and loses the daily grain entirely.
    """

    params = utils.DownloadParams(
        uri=_URI,
        file_prefix=f"{_FILE_PREFIX}_{day.isoformat()}",
        extra_query={
            "shop_cipher": auth.shop_cipher,
            "support_date_ge": day.isoformat(),
            "support_date_lt": (day + datetime.timedelta(days=1)).isoformat(),
        },
    )
    payload = utils.fetch_single(context, auth=auth, params=params)
    return payload.get("data") or {}
