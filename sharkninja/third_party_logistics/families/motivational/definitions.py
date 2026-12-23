"""In this module are the Motivational family's definitions."""

import dagster
from sharkninja.common import utils
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.families.motivational import (
    assets as motivational_assets,
)
from sharkninja.third_party_logistics.families.motivational import (
    jobs,
    schedules,
    sensors,
)

defs = dagster.Definitions(
    assets=utils.AssetLoader(_constants.THIRD_PARTY_LOGISTICS).load(
        motivational_assets
    ),
    jobs=[
        jobs.motivational_cyclecount_migrated_job,
        jobs.motivational_inventory_migrated_job,
    ],
    sensors=[
        sensors.motivational_cyclecount_migrated,
        sensors.motivational_inventory_migrated,
    ],
    schedules=[
        schedules.motivational_cyclecount_migrated_additional_schedule,
        schedules.motivational_inventory_migrated_additional_schedule,
    ],
)
