"""Dagster definitions for the Admitad API project."""

import dagster
from dagster import AssetSelection, ScheduleDefinition, define_asset_job
from sharkninja.common import env_id

from . import _constants
from .assets import actions_report

all_assets = dagster.load_assets_from_modules([actions_report])

# pylint: disable=assignment-from-no-return
admitad_actions_job = define_asset_job(
    name="admitad_actions_job",
    selection=AssetSelection.assets(
        actions_report.admitad_load_actions_to_snowflake
    ).upstream(),
)
# pylint: enable=assignment-from-no-return

admitad_actions_schedule = ScheduleDefinition(
    name="admitad_actions_schedule",
    job=admitad_actions_job,
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    assets=[*all_assets],
    jobs=[admitad_actions_job],
    schedules=[admitad_actions_schedule],
)
