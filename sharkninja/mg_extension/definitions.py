"""Dagster definitions for the MG Extension pipeline."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import pipeline

mg_assets = utils.AssetLoader(_constants.DOMAIN).load(pipeline)

mg_jobs = [
    utils.define_asset_job(
        _constants.DOMAIN,
        "ingest",
        mg_assets,
    )
]

mg_schedules = [
    dagster.ScheduleDefinition(
        name=f"{_constants.DOMAIN}_schedule",
        cron_schedule=_constants.CRON_SCHEDULE,
        execution_timezone=_constants.CRON_TIMEZONE,
        job=mg_jobs[0],
        default_status=env_id.default_schedule_status,
    )
]

all_assets = mg_assets
all_jobs = mg_jobs
all_schedules = mg_schedules

defs = dagster.Definitions(
    assets=all_assets,
    jobs=all_jobs,
    schedules=all_schedules,
)
