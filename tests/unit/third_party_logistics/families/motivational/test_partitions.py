"""In this module are tests for the Motivational partitions."""

import datetime
import pathlib

from sharkninja.common import division
from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)
from sharkninja.third_party_logistics.families.motivational import (
    assets,
    partitions,
)


def test_each_report_offers_only_its_own_merchants() -> None:
    """A merchant a report never receives would only give failing runs."""
    expected = {
        "motivational_cyclecount_migrated": ["2502", "735"],
        "motivational_inventory_migrated": ["142", "2502"],
    }

    for config in motivational_constants.CONFIGS:
        dimensions = {
            dimension.name: dimension.partitions_def
            for dimension in partitions.partitions_def(config).partitions_defs
        }
        merchants = dimensions[
            motivational_constants.MERCHANT_ID
        ].get_partition_keys()

        assert sorted(merchants) == expected[config.identifier]


def test_each_merchant_of_a_date_owns_its_own_object() -> None:
    """Two merchants of one date must not overwrite one S3 object."""
    config = motivational_constants.INVENTORY_CONFIG
    paths = {
        merchant_id: partitions.MerchantPartitionDef(
            data_set_def=assets.data_set_def(config),
            date=datetime.date(2026, 9, 9),
            merchant_id=merchant_id,
        ).path_relative_to_data_set
        for merchant_id in config.merchants.accepted
    }

    assert len(set(paths.values())) == len(config.merchants.accepted)
    assert paths["142"] == pathlib.Path("2026/09/09/142").with_suffix(
        division.COMPRESSED_CSV
    )


def test_a_date_outside_the_range_is_not_a_partition() -> None:
    """Tests the date dimension rejects dates it does not cover."""
    dates = partitions.date_partitions_def()

    assert dates.has_partition_key("2026-09-24")
    assert not dates.has_partition_key("2027-12-31")
    assert not dates.has_partition_key("2024-05-29")


def test_the_dates_start_where_the_deprecated_tables_do() -> None:
    """Tests the whole deprecated history can be replayed."""
    assert partitions.date_partitions_def().get_first_partition_key() == (
        "2024-05-30"
    )
