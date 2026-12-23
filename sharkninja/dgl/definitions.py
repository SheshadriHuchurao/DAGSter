"""In this module is an object which contains shared Dagster definitions."""

# pylint: disable=assignment-from-no-return

from dagster import (
    Definitions,
    ScheduleDefinition,
    define_asset_job,
    load_assets_from_modules,
)

from .assets import dgl_data

dgl_assets = load_assets_from_modules([dgl_data])

dgl_sharkedi_job = define_asset_job(
    name="dgl_sharkedi_job",
    selection="sharkedi_data",
)

dgl_daily_update_schedule = ScheduleDefinition(
    job=dgl_sharkedi_job, cron_schedule="0 0 * * *"
)

defs = Definitions(
    assets=[*dgl_assets],
    jobs=[dgl_sharkedi_job],
    schedules=[dgl_daily_update_schedule],
)
