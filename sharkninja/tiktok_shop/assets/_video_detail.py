"""Video performance detail helpers for TikTok Shop."""

from __future__ import annotations

import datetime
import json
import pathlib

import dagster

from . import _detail_common, utils

_VIDEO_FETCHER = _detail_common.DetailFetcher(
    path_template=("/analytics/202509/shop_videos" "/{item_id}/performance"),
    id_field="video_id",
    label="Video",
    # Concurrent fan-out across videos. Each worker still goes through the
    # shared rate limiter so total request throughput stays bounded. Kept low
    # because TikTok throttles this endpoint's analytics backend (code
    # 36009002) against a quota shared by every shop in the app group.
    max_workers=2,
)


def download_video_performance_detail(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    video_ids: list[str],
    *,
    local_dir: str,
    lookback_days: int = 179,
) -> pathlib.Path:
    """Per-video performance detail covering the full date range.

    Each API call covers the entire lookback window with daily
    granularity, returning all daily intervals in a single response.
    """

    end_date = datetime.datetime.utcnow().date()
    start_date = end_date - datetime.timedelta(days=lookback_days)
    context.log.info(
        "Fetching detail for %s videos from %s to %s",
        len(video_ids),
        start_date.isoformat(),
        end_date.isoformat(),
    )

    output_dir = pathlib.Path(local_dir)
    output_dir.mkdir(exist_ok=True)
    for file in output_dir.glob("*.json"):
        file.unlink()

    outcome = _VIDEO_FETCHER.fetch_for_range(
        context, auth, video_ids, (start_date, end_date)
    )
    context.log.info(
        "%s video detail records fetched (%s skipped, %s failed)",
        len(outcome.records),
        len(outcome.skipped),
        len(outcome.failed),
    )
    _detail_common.verify_detail_completeness(
        context, "Video", video_ids, outcome
    )

    with open(
        output_dir / "video_performance_detail.json",
        "w",
        encoding="utf-8",
    ) as fh:
        json.dump(outcome.records, fh, indent=2)

    context.log.info(
        "Saved %s video detail records for %s-day range",
        len(outcome.records),
        lookback_days,
    )
    return output_dir
