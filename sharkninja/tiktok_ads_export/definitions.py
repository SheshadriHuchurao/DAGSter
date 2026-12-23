"""Dagster definitions for the TikTok Ads Snowflake-to-S3 export."""

import dagster
from sharkninja.common import env_id, utils
from sharkninja.tiktok_ads_export import _constants
from sharkninja.tiktok_ads_export.assets import tiktok_ads

_asset_loader = utils.AssetLoader(_constants.DOMAIN)
_assets = _asset_loader.load(tiktok_ads)

_export_job = utils.define_asset_job(
    _constants.DOMAIN,
    "hourly",
    _assets,
)


@dagster.schedule(
    job=_export_job,
    name=f"{_constants.DOMAIN}_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def _export_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> dagster.RunRequest | dagster.SkipReason:
    """Hourly trigger for the TikTok Ads exports that skips a tick while a
    prior run of the job is still in progress.

    Skipping overlapping ticks keeps runs serialized, so a slow export never
    overlaps the next hour's run and redundantly re-queries Snowflake. The
    tick's hour is pinned onto the run (tag + run key) so both assets export to
    the same ``{YYYY-MM-DD}/{HH}`` partition and retries stay idempotent.
    """
    skip_reason = utils.skip_reason_if_job_running(context, _export_job.name)
    if skip_reason:
        return skip_reason
    run_hour = context.scheduled_execution_time.replace(
        minute=0, second=0, microsecond=0
    ).isoformat()
    return dagster.RunRequest(
        run_key=run_hour,
        tags={_constants.RUN_HOUR_TAG: run_hour},
    )


defs = dagster.Definitions(
    assets=_assets,
    jobs=[_export_job],
    schedules=[_export_schedule],
)
