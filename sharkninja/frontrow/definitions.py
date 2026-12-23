"""Dagster definitions for the frontrow module."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import frontrow_ingestion

# AGENTS.md: assets are discovered from the module rather than read from a
# hand-maintained list, so a new asset cannot drift out of the job.
_asset_loader = utils.AssetLoader(_constants.DOMAIN)
_assets = _asset_loader.load(frontrow_ingestion)

_frontrow_job = utils.define_asset_job(
    _constants.DOMAIN,
    _constants.JOB_NAME_END,
    _assets,
)

_frontrow_daily_schedule = dagster.ScheduleDefinition(
    name=_constants.SCHEDULE_NAME,
    job=_frontrow_job,
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.SCHEDULE_TIMEZONE,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    assets=_assets,
    jobs=[_frontrow_job],
    schedules=[_frontrow_daily_schedule],
)
