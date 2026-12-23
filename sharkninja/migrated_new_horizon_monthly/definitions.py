# pylint: disable=invalid-name
"""Migrated New Horizon Monthly assets and definitions."""

from dagster import (
    AssetSelection,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
    load_assets_from_package_module,
)
from sharkninja.common import env_id

from . import assets
from .assets.nh_001_itemfile_abc import nh_001_itemfile_abc_to_snowflake
from .assets.nh_project_code_by_sku import nh_project_code_by_sku_to_snowflake

CRON_SCHEDULE = "0 17,19,21 1 * *"  # 1st of the month, 12pm/2pm/4pm EST

_monthly_assets = AssetSelection.assets(
    nh_001_itemfile_abc_to_snowflake,
    nh_project_code_by_sku_to_snowflake,
)

new_horizon_monthly_refresh_schedule = ScheduleDefinition(
    job=define_asset_job(
        name="new_horizon_monthly",
        selection=_monthly_assets,
    ),
    cron_schedule=CRON_SCHEDULE,
    default_status=env_id.default_schedule_status,
)

defs = Definitions(
    assets=load_assets_from_package_module(assets),
    schedules=[new_horizon_monthly_refresh_schedule],
)
