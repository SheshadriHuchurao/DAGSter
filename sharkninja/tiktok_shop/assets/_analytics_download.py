"""Download helpers for the TikTok Shop SKU analytics pipelines.

These functions fetch the ``Get Shop SKU Performance List`` endpoint plus
per-SKU ``Get Shop SKU Performance`` detail, and write the results as JSON
files for the analytics assets to upload. They live apart from :mod:`utils` to
keep that module within its line budget.
"""

from __future__ import annotations

import dataclasses
import datetime
import json
import pathlib

import dagster

from .. import constants as tiktok_constants
from . import _detail_common, _id_fetcher, utils

# Returned when the requested date window falls outside the API's valid range
# for a shop (e.g. a date before the shop began collecting analytics). Treated
# as a per-day skip in the daily download loop rather than a hard failure.
_INVALID_DATE_RANGE_CODE = 28001022


_SKU_DETAIL_FETCHER = _detail_common.DetailFetcher(
    path_template="/analytics/202509/shop_skus/{item_id}/performance",
    id_field="sku_id",
    label="SKU",
    # Concurrent fan-out across SKUs. Each worker still goes through the
    # shared rate limiter so total request throughput stays bounded.
    max_workers=5,
)


def _validate_lookback(lookback_days: int, maximum: int) -> None:
    """Reject a window that would silently produce an unusable snapshot.

    Zero or negative downloads nothing while still reporting success, and
    clears the S3 mirror behind it -- a rerun from S3 alone then cannot tell
    that apart from a genuinely silent shop. Beyond the maximum every extra
    day is rejected by the API as out of range.
    """

    if not 1 <= lookback_days <= maximum:
        raise ValueError(
            f"lookback_days must be between 1 and {maximum}, got "
            f"{lookback_days}."
        )


def download_sku_performance(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    *,
    local_dir: str,
    lookback_days: int,
) -> pathlib.Path:
    """Per-SKU performance metrics from TikTok, saved one file set per day.

    The SKU performance endpoint aggregates metrics over the requested date
    range, so each day is fetched separately and a synthetic ``date`` field is
    injected into every record. This yields a per-SKU, per-day time series
    that the job merges on that pair, so a run covering fewer days leaves the
    days it did not fetch alone.
    """

    uri = (
        "https://open-api.tiktokglobalshop.com"
        "/analytics/202509/shop_skus/performance"
    )

    _validate_lookback(
        lookback_days,
        tiktok_constants.SKU_PERFORMANCE_FULL_REFRESH_LOOKBACK_DAYS,
    )
    output_dir = pathlib.Path(local_dir)
    utils.clear_json_files(output_dir)
    template = utils.DownloadParams(
        uri=uri,
        item_field="skus",
        file_prefix="sku_performance",
        extra_query={"page_size": "100", "currency": "USD"},
    )
    _download_daily_paginated(
        context, auth, template, output_dir, lookback_days
    )
    return output_dir


def download_sku_performance_detail(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    *,
    local_dir: str,
    lookback_days: int,
    sku_ids: list[str] | None = None,
) -> pathlib.Path:
    """Per-SKU performance detail from TikTok, one record per SKU.

    ``sku_ids`` narrows the run to the SKUs worth refreshing, normally the
    ones the list table saw activity for. When it is ``None`` the ids are
    discovered from the list endpoint instead, which is the first-load path.
    SKUs whose window falls outside the API range are skipped. All detail
    records are written to one JSON array file.
    """

    _validate_lookback(
        lookback_days,
        tiktok_constants.SKU_PERFORMANCE_DETAIL_FULL_REFRESH_LOOKBACK_DAYS,
    )
    if sku_ids is None:
        context.log.info(
            "No list history to work from; discovering ids from the API"
        )
        sku_ids = _id_fetcher.cap_discovered_ids(
            context,
            _id_fetcher.fetch_sku_ids(
                context, auth, lookback_days=lookback_days
            ),
            "SKU",
        )
    end_date = datetime.datetime.utcnow().date()
    start_date = end_date - datetime.timedelta(days=lookback_days)

    output_dir = pathlib.Path(local_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    utils.clear_json_files(output_dir)

    outcome = _SKU_DETAIL_FETCHER.fetch_for_range(
        context, auth, sku_ids, (start_date, end_date)
    )
    context.log.info(
        "%s SKU detail records fetched (%s skipped, %s failed)",
        len(outcome.records),
        len(outcome.skipped),
        len(outcome.failed),
    )
    _detail_common.verify_detail_completeness(context, "SKU", sku_ids, outcome)
    file_name = output_dir / "sku_performance_detail.json"
    with open(file_name, "w", encoding="utf-8") as fh:
        json.dump(outcome.records, fh, indent=2)
    return output_dir


def download_video_performance(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    *,
    local_dir: str,
    lookback_days: int = 1,
) -> pathlib.Path:
    """Per-video performance metrics from TikTok, saved one file set per day.

    Each day is fetched separately so every record maps to a single date.
    For scheduled daily runs the default lookback of 1 fetches yesterday only.
    """

    uri = "https://open-api.tiktokglobalshop.com/analytics/202509/shop_videos/performance"

    _validate_lookback(
        lookback_days,
        tiktok_constants.VIDEO_PERFORMANCE_FULL_REFRESH_LOOKBACK_DAYS,
    )
    output_dir = pathlib.Path(local_dir)
    utils.clear_json_files(output_dir)

    template = utils.DownloadParams(
        uri=uri,
        item_field="shop_videos",
        file_prefix="video_performance",
        extra_query={"page_size": "100", "currency": "USD"},
        alternate_item_fields=("videos", "video_list"),
    )
    _download_daily_paginated(
        context, auth, template, output_dir, lookback_days
    )

    return output_dir


def _download_daily_paginated(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    template: utils.DownloadParams,
    output_dir: pathlib.Path,
    lookback_days: int,
) -> None:
    """Per-day download of a paginated analytics endpoint from a template."""
    end_date = datetime.datetime.utcnow().date()
    for day_offset in range(lookback_days, 0, -1):
        day = end_date - datetime.timedelta(days=day_offset)
        next_day = day + datetime.timedelta(days=1)
        context.log.info(
            "Fetching %s for %s", template.file_prefix, day.isoformat()
        )
        params = dataclasses.replace(
            template,
            file_prefix=f"{template.file_prefix}_{day.isoformat()}",
            extra_query={
                **template.extra_query,
                "shop_cipher": auth.shop_cipher,
                "start_date_ge": day.isoformat(),
                "end_date_lt": next_day.isoformat(),
            },
        )
        try:
            utils.download_paginated_data(
                context, auth=auth, params=params, output_dir=output_dir
            )
        except utils.TikTokAPIError as exc:
            # A day before the shop's data became available falls outside the
            # API's valid range and returns code 28001022. Skip that day -- a
            # newer shop simply has fewer days of history -- rather than
            # failing the whole job.
            if exc.code == _INVALID_DATE_RANGE_CODE:
                context.log.warning(
                    "Skipping %s for %s (code %s: %s)",
                    template.file_prefix,
                    day.isoformat(),
                    exc.code,
                    exc,
                )
                continue
            raise
        utils.inject_date_into_page_files(output_dir, params.file_prefix, day)
