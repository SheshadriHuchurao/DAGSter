"""Dagster definitions for the HAP allocation pipeline."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import pipeline

hap_assets = utils.AssetLoader(_constants.DOMAIN).load(pipeline)

hap_jobs = [
    utils.define_asset_job(
        _constants.DOMAIN,
        "ingest",
        hap_assets,
    )
]


@dagster.schedule(
    name=f"{_constants.DOMAIN}_schedule",
    cron_schedule=_constants.CRON_SCHEDULE,
    execution_timezone=_constants.CRON_TIMEZONE,
    job=hap_jobs[0],
    default_status=env_id.default_schedule_status,
)
def _hap_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> dagster.RunRequest | dagster.SkipReason:
    """Every-two-hours trigger that skips a tick while a run is in progress.

    Two runs at once can both insert the same new keys.
    """
    skip_reason = utils.skip_reason_if_job_running(context, hap_jobs[0].name)
    return skip_reason or dagster.RunRequest()


hap_schedules = [_hap_schedule]

all_assets = hap_assets
all_jobs = hap_jobs
all_schedules = hap_schedules

defs = dagster.Definitions(
    assets=all_assets,
    jobs=all_jobs,
    schedules=all_schedules,
)
