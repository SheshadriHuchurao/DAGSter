"""Dagster definitions for the Bloomreach project."""

from dagster import (
    Definitions,
    ScheduleDefinition,
    load_assets_from_package_module,
)

from . import assets as project_assets
from . import constants
from .assets.etl import bloomreach_etl_job

all_assets = load_assets_from_package_module(
    project_assets, group_name=constants.GROUP_NAME
)

defs = Definitions(
    assets=[*all_assets],
    jobs=[bloomreach_etl_job],
    schedules=[
        ScheduleDefinition(
            name="bloomreach_etl_job_schedule",
            job=bloomreach_etl_job,
            cron_schedule="0 7,19 * * *",
        )
    ],
)
