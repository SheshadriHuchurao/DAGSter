"""In this module are the Metro family's definitions."""

import dagster
from sharkninja.common import utils
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.families.metro import (
    assets as metro_assets,
)
from sharkninja.third_party_logistics.families.metro import (
    jobs,
    schedules,
    sensors,
)

defs = dagster.Definitions(
    assets=utils.AssetLoader(_constants.THIRD_PARTY_LOGISTICS).load(
        metro_assets
    ),
    jobs=[
        jobs.metro_d2c_cyclecount_migrated_job,
        jobs.metro_rtl_cyclecount_migrated_job,
        jobs.metro_inventory_migrated_job,
    ],
    sensors=[
        sensors.metro_d2c_cyclecount_migrated,
        sensors.metro_rtl_cyclecount_migrated,
        sensors.metro_inventory_migrated,
    ],
    schedules=[
        schedules.metro_d2c_cyclecount_migrated_additional_schedule,
        schedules.metro_rtl_cyclecount_migrated_additional_schedule,
        schedules.metro_inventory_migrated_additional_schedule,
    ],
)
