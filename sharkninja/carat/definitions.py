"""Dagster definitions for the Carat Spend pipeline."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import pipeline

carat_assets = utils.AssetLoader(_constants.DOMAIN).load(pipeline)

carat_jobs = [
    utils.define_asset_job(
        _constants.DOMAIN,
        "ingest",
        carat_assets,
    )
]

carat_schedules = [
    dagster.ScheduleDefinition(
        name=f"{_constants.DOMAIN}_schedule",
        cron_schedule=_constants.CRON_SCHEDULE,
        execution_timezone=_constants.CRON_TIMEZONE,
        job=carat_jobs[0],
        default_status=env_id.default_schedule_status,
    )
]

all_assets = carat_assets
all_jobs = carat_jobs
all_schedules = carat_schedules

defs = dagster.Definitions(
    assets=all_assets,
    jobs=all_jobs,
    schedules=all_schedules,
)
