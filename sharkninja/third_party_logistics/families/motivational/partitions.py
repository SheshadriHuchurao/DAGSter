"""In this module are the Motivational partitions and their S3 layout."""

import dataclasses
import datetime
import pathlib

import dagster
from sharkninja.common import division
from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)


def date_partitions_def() -> dagster.DailyPartitionsDefinition:
    """The date dimension; `end_offset=1` as files land the next day."""
    return dagster.DailyPartitionsDefinition(
        start_date=motivational_constants.PARTITION_START_DATE,
        end_offset=1,
    )


def partitions_def(
    config: motivational_constants.MotivationalReportConfig,
) -> dagster.MultiPartitionsDefinition:
    """One report's partitions: every date crossed with its own merchants."""
    return dagster.MultiPartitionsDefinition(
        {
            motivational_constants.DATE: date_partitions_def(),
            motivational_constants.MERCHANT_ID: (
                dagster.StaticPartitionsDefinition(
                    sorted(config.merchants.accepted)
                )
            ),
        }
    )


def partition_key(
    date: datetime.date, merchant_id: str
) -> dagster.MultiPartitionKey:
    """The partition key for one merchant's delivery on one date."""
    return dagster.MultiPartitionKey(
        {
            motivational_constants.DATE: date.isoformat(),
            motivational_constants.MERCHANT_ID: merchant_id,
        }
    )


def partition_date(context: dagster.AssetExecutionContext) -> datetime.date:
    """The date dimension of the partition being loaded."""
    return datetime.date.fromisoformat(
        context.partition_key.keys_by_dimension[motivational_constants.DATE]
    )


def partition_merchant_id(context: dagster.AssetExecutionContext) -> str:
    """The merchant dimension of the partition being loaded."""
    return context.partition_key.keys_by_dimension[
        motivational_constants.MERCHANT_ID
    ]


@dataclasses.dataclass(frozen=True, kw_only=True)
class MerchantPartitionDef(division.PartitionDef):
    """One merchant's object for one date: `yyyy/mm/dd/<merchant>.csv.gz`.

    One object per partition, so a load copies only its own delivery.
    """

    date: datetime.date
    merchant_id: str

    def __post_init__(self) -> None:
        path_tail = (
            pathlib.Path(self.date.strftime("%Y/%m/%d")) / self.merchant_id
        ).with_suffix(self.extension)
        object.__setattr__(self, "path", self.data_set_def.path / path_tail)
        object.__setattr__(self, "path_relative_to_data_set", path_tail)


def build_partition_def(
    data_set: division.PartitionedDataSetDef,
    context: dagster.AssetExecutionContext,
) -> division.PartitionDef:
    """Where this partition's object lives in the data set."""
    return MerchantPartitionDef(
        data_set_def=data_set,
        date=partition_date(context),
        merchant_id=partition_merchant_id(context),
    )
