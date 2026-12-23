"""Dagster definitions for the SFCC EMEA inventory ingestion."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from . import assets as sfcc_inventory_emea_assets

_asset_loader = utils.AssetLoader(_constants.SFCC_INVENTORY_EMEA)
_all_assets = _asset_loader.load(sfcc_inventory_emea_assets)

_inventory_job = utils.define_asset_job(
    _constants.SFCC_INVENTORY_EMEA,
    "all",
    _all_assets,
)

# Run every hour to catch files as they land in S3 throughout the day.
_hourly_schedule = dagster.ScheduleDefinition(
    name=f"{_constants.GROUP_NAME}_hourly",
    cron_schedule="0 * * * *",
    execution_timezone="UTC",
    job=_inventory_job,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    assets=_all_assets,
    jobs=[_inventory_job],
    schedules=[_hourly_schedule],
)
