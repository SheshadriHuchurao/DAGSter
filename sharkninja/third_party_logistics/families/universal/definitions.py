"""In this module are the Universal family's definitions."""

import dagster
from sharkninja.common import utils
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.families.universal import (
    assets as universal_assets,
)
from sharkninja.third_party_logistics.families.universal import (
    jobs,
    schedules,
    sensors,
)

defs = dagster.Definitions(
    assets=utils.AssetLoader(_constants.THIRD_PARTY_LOGISTICS).load(
        universal_assets
    ),
    jobs=[
        jobs.universal_inventory_migrated_job,
        jobs.universal_cyclecount_migrated_job,
    ],
    sensors=[
        sensors.universal_inventory_migrated,
        sensors.universal_cyclecount_migrated,
    ],
    schedules=[
        schedules.universal_inventory_migrated_additional_schedule,
        schedules.universal_cyclecount_migrated_additional_schedule,
    ],
)
