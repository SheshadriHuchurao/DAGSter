"""Dagster definitions for the Kyra module: the TikTok Shop export to Kyra
and the social posts ingestion from Kyra."""

import dagster
from sharkninja.common import env_id, utils
from sharkninja.kyra import _constants
from sharkninja.kyra.assets import (
    social_media_posts,
    tiktok_shop_video_performance,
)

_asset_loader = utils.AssetLoader(_constants.DOMAIN)
_assets = _asset_loader.load(tiktok_shop_video_performance)
_ingest_assets = _asset_loader.load(social_media_posts)

_kyra_job = utils.define_asset_job(
    _constants.DOMAIN,
    "tiktok_shop_video_performance",
    _assets,
)

# One job per feed, so each feed keeps its own cadence and skip-while-running.
_ingest_jobs = {
    feed.asset_name: utils.define_asset_job(
        _constants.DOMAIN,
        f"{feed.asset_name}_ingest",
        [a for a in _ingest_assets if a.key.path[-1] == feed.asset_name],
    )
    for feed in _constants.FEEDS
}


@dagster.schedule(
    job=_kyra_job,
    name=f"{_constants.DOMAIN}_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def _kyra_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> dagster.RunRequest | dagster.SkipReason:
    """Hourly trigger for the TikTok Shop video performance export that skips a
    tick while a prior export run is still in progress.

    The export overwrites one ``{YYYY-MM-DD}.csv.gz`` object per day, so two
    concurrent runs could race and let an older run's upload replace a newer
    run's. Skipping overlapping ticks keeps runs serialized, so the most recent
    completed run always holds the latest data.
    """
    skip_reason = utils.skip_reason_if_job_running(context, _kyra_job.name)
    return skip_reason or dagster.RunRequest()


def _ingest_schedule(feed: _constants.Feed) -> dagster.ScheduleDefinition:
    """The schedule for one feed's ingest job, on the feed's own cron."""
    job = _ingest_jobs[feed.asset_name]

    @dagster.schedule(
        job=job,
        name=f"{_constants.DOMAIN}_{feed.asset_name}_schedule",
        cron_schedule=feed.cron,
        execution_timezone=_constants.TIMEZONE,
        default_status=env_id.default_schedule_status,
    )
    def _schedule(
        context: dagster.ScheduleEvaluationContext,
    ) -> dagster.RunRequest | dagster.SkipReason:
        """Starts the feed's load. It skips a tick while the previous run
        loads, such as during the first load."""
        skip_reason = utils.skip_reason_if_job_running(context, job.name)
        return skip_reason or dagster.RunRequest()

    return _schedule


defs = dagster.Definitions(
    assets=[*_assets, *_ingest_assets],
    jobs=[_kyra_job, *_ingest_jobs.values()],
    schedules=[
        _kyra_schedule,
        *(_ingest_schedule(feed) for feed in _constants.FEEDS),
    ],
)
