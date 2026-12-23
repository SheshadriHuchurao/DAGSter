"""In this module are tests for the Universal S3 layout."""

import datetime
import pathlib

from sharkninja.common import division
from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)
from sharkninja.third_party_logistics.families.universal import (
    assets,
    partitions,
)


def _path(file_name: str) -> pathlib.Path:
    """The object one file of 2026-08-31 is uploaded to."""
    return partitions.FilePartitionDef(
        data_set_def=assets.data_set_def(
            universal_constants.CYCLECOUNT_CONFIG
        ),
        date=datetime.date(2026, 8, 31),
        file_name=file_name,
    ).path_relative_to_data_set


def test_each_file_of_a_date_owns_its_own_object() -> None:
    """Two files of one date must not overwrite each other."""
    morning = _path("SN Cycle counts 08.31.2026-08.31.2026-14-44.csv")
    evening = _path("SN Cycle counts 08.31.2026-08.31.2026-18-30.csv")

    assert morning != evening
    assert morning == pathlib.Path(
        "2026/08/31/SN_Cycle_counts_08_31_2026-08_31_2026-14-44"
        + division.COMPRESSED_CSV
    )


def test_the_dates_start_where_the_deprecated_rows_do() -> None:
    """Tests the earliest count date the deprecated tables hold is a
    partition, so no history is lost."""
    assert partitions.partitions_def().get_first_partition_key() == (
        "2024-10-11"
    )
