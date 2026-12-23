"""Dagster definitions for the Verint project."""

# pylint: disable=assignment-from-no-return
from dagster import (
    Definitions,
    ScheduleDefinition,
    define_asset_job,
    load_assets_from_package_module,
)
from sharkninja.common import env_id

from . import _constants
from . import assets as project_assets

all_assets = load_assets_from_package_module(
    project_assets, group_name=_constants.GROUP_NAME
)

verint_job = define_asset_job(
    name="verint_ingest_job",
    selection="verint_pipeline",
)

verint_schedule = ScheduleDefinition(
    name="verint_daily_schedule",
    job=verint_job,
    cron_schedule="0 6 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)


defs = Definitions(
    assets=[*all_assets],
    jobs=[verint_job],
    schedules=[verint_schedule],
)
