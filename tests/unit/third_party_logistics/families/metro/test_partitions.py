"""In this module are tests for the Metro partitions."""

import datetime
import pathlib

from sharkninja.common import division
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    partitions,
)


def test_the_partitions_reach_the_deprecated_tables_history() -> None:
    """Tests the earliest deprecated load is a partition, but not before."""
    dates = partitions.partitions_def()

    assert dates.has_partition_key("2024-10-07")
    assert not dates.has_partition_key("2024-09-30")
    assert not dates.has_partition_key("2425-01-07")


def test_each_file_of_a_date_owns_its_own_object() -> None:
    """The object sits under the delivered name, which the `COPY` reads
    back as `_file_name`."""
    data_set = division.PartitionedDataSetDef(
        _constants.THIRD_PARTY_LOGISTICS,
        metro_constants.RTL_CYCLECOUNT_CONFIG.identifier,
    )
    paths = [
        partitions.DeliveryPartitionDef(
            data_set_def=data_set,
            date=datetime.date(2026, 6, 12),
            file_name=f"CYCLE COUNT (RETAIL)- 06-12-2026  B#{batch}.csv",
        )
        for batch in (5, 6)
    ]

    assert [path.path_relative_to_data_set for path in paths] == [
        pathlib.Path(
            f"2026/06/12/CYCLE COUNT (RETAIL)- 06-12-2026  B#{batch}.csv"
            "/delivery.csv.gz"
        )
        for batch in (5, 6)
    ]
    assert all(
        path.path == data_set.path / path.path_relative_to_data_set
        for path in paths
    )
