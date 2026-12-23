"""Dagster definitions for the SFCC DTC inventory ingestion."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from . import assets as sfcc_inventory_assets

_asset_loader = utils.AssetLoader(_constants.SFCC_INVENTORY_DTC)
_all_assets = _asset_loader.load(sfcc_inventory_assets)


def _define_inventory_job(
    assets: list[dagster.AssetsDefinition],
) -> (
    dagster._core.definitions.unresolved_asset_job_definition.UnresolvedAssetJobDefinition
):
    """Creates the SFCC inventory job definition."""

    return dagster.define_asset_job(
        name="sfcc_inventory_dtc",
        selection=assets,
        tags={"domain": _constants.GROUP_NAME},
    )


_inventory_job = _define_inventory_job(_all_assets)

_hourly_schedule = dagster.ScheduleDefinition(
    name="sfcc_inventory_dtc_hourly",
    cron_schedule="0 * * * *",
    job=_inventory_job,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    assets=_all_assets,
    jobs=[_inventory_job],
    schedules=[_hourly_schedule],
)
