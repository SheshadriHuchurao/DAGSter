"""Dagster definitions for the Havas Spyne pipeline."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import pipeline

havas_assets = utils.AssetLoader(_constants.DOMAIN).load(pipeline)

havas_jobs = [
    utils.define_asset_job(
        _constants.DOMAIN,
        "ingest",
        havas_assets,
    )
]

havas_schedules = [
    dagster.ScheduleDefinition(
        name=f"{_constants.DOMAIN}_schedule",
        cron_schedule=_constants.CRON_SCHEDULE,
        execution_timezone=_constants.CRON_TIMEZONE,
        job=havas_jobs[0],
        default_status=env_id.default_schedule_status,
    )
]

all_assets = havas_assets
all_jobs = havas_jobs
all_schedules = havas_schedules

defs = dagster.Definitions(
    assets=all_assets,
    jobs=all_jobs,
    schedules=all_schedules,
)
