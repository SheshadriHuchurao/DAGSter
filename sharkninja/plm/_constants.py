"""In this module are constants shared within this package."""

from typing import Final

import dagster
from sharkninja.common import division

PLM: Final = division.DomainName("plm")
PARTITIONS_DEF: Final = dagster.StaticPartitionsDefinition(
    [
        "sku_and_all_package_relations",
        "sku_and_battery_relations",
        "sku_and_collateral_relations",
        "sku_and_component_relations",
        "sku_information",
        "sku_and_package_relations",
    ]
)
