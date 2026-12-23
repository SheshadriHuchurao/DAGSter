"""Day-by-day download helpers for the TikTok Shop 202605 performance lists.

The ``202605`` shop video and shop product performance endpoints report
metrics aggregated over the requested ``[start_date_ge, end_date_lt)`` window
and carry no per-record date, nor do they accept a granularity parameter. A
single ranged call therefore cannot produce a dated series, so both endpoints
are fetched one day at a time and the day is stamped onto every record.

No volume is lost by doing so: the counting metrics (GMV, orders, clicks,
impressions) sum across the daily calls to exactly what one ranged call over
the same window returns, because TikTok does not deduplicate across days.
That also means the rows are a **daily-grain series, not a set of summable
period totals**. Rates and averages -- ``click_through_rate``, AOV,
``avg_customers`` -- are per-day figures that must be recomputed from their
components rather than summed, and the ``unique_*`` counts are unique within
a day only, so summing them overstates distinct users over a period.

Both endpoints also enforce a rolling floor on ``start_date_ge`` of roughly
:data:`~sharkninja.tiktok_shop.constants.PERFORMANCE_MAX_HISTORY_DAYS` days
before today. That floor cannot be worked around by requesting smaller
chunks, so anything older is unreachable and the Snowflake history must be
retained rather than rebuilt.
"""

from __future__ import annotations

import dataclasses
import datetime
import pathlib

import dagster

from .. import constants as tiktok_constants
from . import _daily_window, utils

_BASE_URI = "https://open-api.tiktokglobalshop.com/analytics/202605"

# Returned when the requested date window falls outside the API's valid range
# for a shop (a date before the shop began collecting analytics, or one older
# than the endpoint's rolling history floor). Treated as a per-day skip rather
# than a hard failure so a young shop still yields the days it does have.
_INVALID_DATE_RANGE_CODE = 28001022

# ``page_size`` is the documented maximum for both endpoints. Several money
# fields document that they ignore a USD request and report local currency
# anyway, but every amount carries its own currency code, so the stored
# records stay unambiguous.
_COMMON_QUERY = {"page_size": 100, "currency": "USD"}


def download_video_performance_funnel(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    *,
    local_dir: str,
    lookback_days: int,
) -> pathlib.Path:
    """Per-video performance records, one JSON page set per day.

    Every account type is requested so affiliate and marketing videos are
    included alongside the shop's own posts.
    """

    template = utils.DownloadParams(
        uri=f"{_BASE_URI}/shop_videos/performance",
        item_field="videos",
        file_prefix="video_performance_funnel",
        extra_query={**_COMMON_QUERY, "account_type": "ALL"},
    )
    return _download_daily(context, auth, template, local_dir, lookback_days)


def download_product_performance_funnel(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    *,
    local_dir: str,
    lookback_days: int,
) -> pathlib.Path:
    """Per-product performance records, one JSON page set per day.

    Products of every status are requested so a product that goes inactive
    mid-window keeps reporting the days it was still selling.
    """

    template = utils.DownloadParams(
        uri=f"{_BASE_URI}/shop_products/performance",
        item_field="products",
        file_prefix="product_performance_funnel",
        extra_query={**_COMMON_QUERY, "product_status_filter": "ALL"},
    )
    return _download_daily(context, auth, template, local_dir, lookback_days)


def _download_daily(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    template: utils.DownloadParams,
    local_dir: str,
    lookback_days: int,
) -> pathlib.Path:
    """The directory holding one page set per day in the requested window.

    Stale files are cleared first because the S3 upload mirrors this
    directory and the Snowflake stage must hold only the current window.
    Days the API rejects as out of range are skipped, so a shop with less
    history than the window still yields the days it does have.
    """

    output_dir, days = _daily_window.prepare_daily_window(
        local_dir,
        lookback_days=lookback_days,
        max_days=tiktok_constants.PERFORMANCE_MAX_HISTORY_DAYS,
    )

    skipped = 0
    for day in days:
        if not _download_day(context, auth, template, output_dir, day):
            skipped += 1
    if skipped:
        context.log.info(
            "%s of %s days were outside the API's available range",
            skipped,
            lookback_days,
        )
    return output_dir


def _download_day(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    template: utils.DownloadParams,
    output_dir: pathlib.Path,
    day: datetime.date,
) -> bool:
    """Whether the API had data for a single day, which is written on success.

    ``end_date_lt`` is exclusive, so a single day is requested as the
    half-open range from that day to the next.
    """

    file_prefix = f"{template.file_prefix}_{day.isoformat()}"
    params = dataclasses.replace(
        template,
        file_prefix=file_prefix,
        extra_query={
            **template.extra_query,
            "shop_cipher": auth.shop_cipher,
            "start_date_ge": day.isoformat(),
            "end_date_lt": (day + datetime.timedelta(days=1)).isoformat(),
        },
    )
    try:
        utils.download_paginated_data(
            context,
            auth=auth,
            params=params,
            output_dir=output_dir,
        )
    except utils.TikTokAPIError as exc:
        if exc.code != _INVALID_DATE_RANGE_CODE:
            raise
        context.log.warning(
            "Skipping %s for %s (code %s): outside the API's date range",
            template.file_prefix,
            day.isoformat(),
            exc.code,
        )
        return False
    utils.inject_date_into_page_files(output_dir, file_prefix, day)
    return True
