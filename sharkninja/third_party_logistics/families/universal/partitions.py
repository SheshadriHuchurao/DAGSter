"""In this module are the Universal partitions and their S3 layout."""

import dataclasses
import datetime
import pathlib
import re
from typing import Final

import dagster
from sharkninja.common import division
from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)

# Delivered names carry spaces and dots. Dots go too, or `with_suffix`-style
# handling would read `.2026-14-44` as an extension and merge two files.
_UNSAFE: Final = re.compile(r"[^A-Za-z0-9_-]+")


def partitions_def() -> dagster.DailyPartitionsDefinition:
    """The date a delivery covers, which is the day it lands."""
    return dagster.DailyPartitionsDefinition(
        start_date=universal_constants.PARTITION_START_DATE,
        end_offset=1,
    )


@dataclasses.dataclass(frozen=True, kw_only=True)
class FilePartitionDef(division.PartitionDef):
    """One delivered file of one date: `yyyy/mm/dd/<file>.csv.gz`.

    One object per file, so a second file of a date loads beside the first.
    """

    date: datetime.date
    file_name: str

    def __post_init__(self) -> None:
        stem = _UNSAFE.sub("_", pathlib.PurePath(self.file_name).stem)
        path_tail = pathlib.Path(self.date.strftime("%Y/%m/%d")) / (
            stem + self.extension
        )
        object.__setattr__(self, "path", self.data_set_def.path / path_tail)
        object.__setattr__(self, "path_relative_to_data_set", path_tail)
