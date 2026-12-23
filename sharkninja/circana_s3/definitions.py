"""Dagster definitions for the Circana S3 ingestion pipeline."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import pipeline

circana_assets = utils.AssetLoader(_constants.DOMAIN).load(pipeline)

circana_jobs = [
    utils.define_asset_job(
        _constants.DOMAIN,
        "ingest",
        circana_assets,
    )
]

circana_schedules = [
    dagster.ScheduleDefinition(
        name=f"{_constants.DOMAIN}_schedule",
        cron_schedule=_constants.CRON_SCHEDULE,
        execution_timezone=_constants.CRON_TIMEZONE,
        job=circana_jobs[0],
        default_status=env_id.default_schedule_status,
    )
]

all_assets = circana_assets
all_jobs = circana_jobs
all_schedules = circana_schedules

defs = dagster.Definitions(
    assets=all_assets,
    jobs=all_jobs,
    schedules=all_schedules,
)
