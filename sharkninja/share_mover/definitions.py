"""In this module is an object which contains shared Dagster definitions."""

from dagster import Definitions, load_assets_from_modules

from .assets import data_lake_sync
from .jobs import (
    listrak_full_sync_job,
    salesforce_prod_data_sync_job,
    salesforce_qa_data_sync_job,
    trackstreet_data_sync_job,
    yipit_data_sync_job,
)
from .schedules import (
    listrak_daily_update_schedule,
    salesforce_prod_update_schedule,
    salesforce_qa_update_schedule,
    trackstreet_daily_update_schedule,
    yipit_daily_update_schedule,
)

share_mover_assets = load_assets_from_modules([data_lake_sync])

defs = Definitions(
    assets=[*share_mover_assets],
    jobs=[
        yipit_data_sync_job,
        trackstreet_data_sync_job,
        listrak_full_sync_job,
        salesforce_qa_data_sync_job,
        salesforce_prod_data_sync_job,
    ],
    schedules=[
        yipit_daily_update_schedule,
        trackstreet_daily_update_schedule,
        listrak_daily_update_schedule,
        salesforce_qa_update_schedule,
        salesforce_prod_update_schedule,
    ],
)
