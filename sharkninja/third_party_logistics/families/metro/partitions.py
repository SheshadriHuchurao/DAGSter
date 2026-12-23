"""In this module are the Metro partitions and their S3 layout."""

import dataclasses
import datetime
import pathlib

import dagster
from sharkninja.common import division
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)


def partitions_def() -> dagster.DailyPartitionsDefinition:
    """The date partitions; `end_offset=1` as files land the next day."""
    return dagster.DailyPartitionsDefinition(
        start_date=metro_constants.PARTITION_START_DATE,
        end_offset=1,
    )


def partition_date(context: dagster.AssetExecutionContext) -> datetime.date:
    """The date of the partition being loaded."""
    return datetime.date.fromisoformat(context.partition_key)


@dataclasses.dataclass(frozen=True, kw_only=True)
class DeliveryPartitionDef(division.PartitionDef):
    """One delivered file of one date: `yyyy/mm/dd/<file>/delivery.csv.gz`."""

    date: datetime.date
    file_name: str

    def __post_init__(self) -> None:
        path_tail = (
            pathlib.Path(self.date.strftime("%Y/%m/%d"))
            / self.file_name
            / metro_constants.OBJECT_STEM
        ).with_suffix(self.extension)
        object.__setattr__(self, "path", self.data_set_def.path / path_tail)
        object.__setattr__(self, "path_relative_to_data_set", path_tail)
