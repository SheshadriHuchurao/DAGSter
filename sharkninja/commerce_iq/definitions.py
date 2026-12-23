"""In this module is an object which contains shared Dagster definitions."""

from dagster import Definitions, load_assets_from_modules

from .assets import data_lake_sync
from .jobs import commerce_iq_data_sync_job
from .schedules import commerce_iq_daily_update_schedule

commerce_iq_assets = load_assets_from_modules([data_lake_sync])

defs = Definitions(
    assets=[*commerce_iq_assets],
    jobs=[commerce_iq_data_sync_job],
    schedules=[commerce_iq_daily_update_schedule],
)
