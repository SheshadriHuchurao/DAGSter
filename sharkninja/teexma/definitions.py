"""Dagster definitions for the TEEXMA project."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import teexma_assets

_asset_loader = utils.AssetLoader(_constants.DOMAIN)
all_assets = _asset_loader.load(teexma_assets)

teexma_job = utils.define_asset_job(
    _constants.DOMAIN,
    "ingest",
    all_assets,
    executor_def=dagster.in_process_executor,
)


@dagster.schedule(
    job=teexma_job,
    name=f"{_constants.DOMAIN}_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def teexma_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> dagster.RunRequest | dagster.SkipReason:
    """A full TEEXMA load every day, skipped while a run is in progress.

    Two runs at the same time could delete each other's S3 run folders.
    """
    skip_reason = utils.skip_reason_if_job_running(context, teexma_job.name)
    return skip_reason or dagster.RunRequest()


defs = dagster.Definitions(
    assets=all_assets,
    jobs=[teexma_job],
    schedules=[teexma_schedule],
)
