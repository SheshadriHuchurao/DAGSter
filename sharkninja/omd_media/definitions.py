"""Dagster definitions for the OMD pipeline."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import pipeline

omd_media_assets = utils.AssetLoader(_constants.DOMAIN).load(pipeline)

omd_media_job = utils.define_asset_job(
    _constants.DOMAIN,
    "ingest",
    omd_media_assets,
)

omd_media_schedule = dagster.ScheduleDefinition(
    name=f"{_constants.DOMAIN}_schedule",
    cron_schedule=_constants.CRON_SCHEDULE,
    execution_timezone=_constants.CRON_TIMEZONE,
    job=omd_media_job,
    default_status=env_id.default_schedule_status,
)

all_assets = omd_media_assets
all_jobs = [omd_media_job]
all_schedules = [omd_media_schedule]

defs = dagster.Definitions(
    assets=all_assets,
    jobs=all_jobs,
    schedules=all_schedules,
)
