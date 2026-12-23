"""In this module is an object which contains shared Dagster definitions."""

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    ScheduleDefinition,
    load_assets_from_modules,
)

from .assets import fivetran_trigger_resync

fivetran_assets = load_assets_from_modules([fivetran_trigger_resync])

fivetran_resync_schedule = ScheduleDefinition(
    name="fivetran_resync_schedule",
    target=AssetSelection.groups("fivetran_assets"),
    cron_schedule="55 9,21 * * *",
    execution_timezone="Europe/London",
    default_status=DefaultScheduleStatus.RUNNING,
)
defs = Definitions(
    assets=[*fivetran_assets], schedules=[fivetran_resync_schedule]
)
