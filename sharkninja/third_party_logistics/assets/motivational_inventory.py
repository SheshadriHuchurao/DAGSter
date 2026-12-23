"""This module contains Motivational inventory assets."""

import dataclasses
import datetime
import pathlib
import string
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.third_party_logistics import _constants

# The data set is named "motivational_inventory_2" because a deprecated Dagster
# pipeline
# <https://github.com/SN-DATA/DAGSTER/blob/e2db1e4d28d1bc2c2da6fe4ea31aa38f866327c2/Models/ThirdPartyLogisticsETL/sftp_configs.py#L132-L141>
# populates the Snowflake table "motivational_inventory".
DATA_SET_DEF: Final = division.PartitionedDataSetDef(
    _constants.THIRD_PARTY_LOGISTICS,
    "motivational_inventory_2",
)
DATE: Final = "date"
MERCHANT_ID: Final = "merchant_id"
INITIAL_SFTP_DIRECTORY: Final = pathlib.Path("/motivational/Inventory")
_ARCHIVE_SFTP_DIRECTORY: Final = pathlib.Path(
    "/archive/Motivational_Archive/Inventory"
)
MERCHANT_IDS: Final = ("142", "2502")
_PARTITIONS_DEF: Final = dagster.MultiPartitionsDefinition(
    {
        DATE: dagster.DailyPartitionsDefinition(start_date="2024-05-01"),
        MERCHANT_ID: dagster.StaticPartitionsDefinition(MERCHANT_IDS),
    }
)
_FILE_NAME_TEMPLATE: Final = string.Template(
    "${merchant_id}-ClientInventory-${hyphen_free_date}.txt"
)
_DOWNLOAD_DIR: Final = pathlib.Path("./tmp_motivational")


@dataclasses.dataclass(frozen=True, kw_only=True)
class _PartitionDef(division.PartitionDef):
    """A partition definition for the Motivational inventory assets."""

    date: datetime.date
    merchant_id: int

    def __post_init__(self) -> None:
        date_dirs = self.date.strftime("%Y/%m/%d")
        date_path = pathlib.Path(date_dirs)
        with_merchant_id = date_path / str(self.merchant_id)
        path_tail = with_merchant_id.with_suffix(self.extension)
        path = self.data_set_def.path / path_tail
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "path_relative_to_data_set", path_tail)


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(compute_kind=constants.SFTP, partitions_def=_PARTITIONS_DEF)
def motivational_inventory_archived(
    context: dagster.AssetExecutionContext,
    multiple_sftp_resource: sftp.Resource,
) -> pathlib.Path:
    """A Motivational inventory file archived on the SFTP server."""
    file_name = _form_file_name(context)
    return sftp.archive(
        context.log,
        multiple_sftp_resource,
        file_name,
        INITIAL_SFTP_DIRECTORY,
        _ARCHIVE_SFTP_DIRECTORY,
    )


@dagster.asset(
    compute_kind=constants.SFTP,
    partitions_def=_PARTITIONS_DEF,
    ins={"file_path": dagster.AssetIn("motivational_inventory_archived")},
)
def motivational_inventory_local(
    context: dagster.AssetExecutionContext,
    multiple_sftp_resource: sftp.Resource,
    file_path: pathlib.Path,
) -> pathlib.Path:
    """A raw Motivational inventory file on the local file system."""
    return utils.download_file_from_sftp(
        context, file_path, multiple_sftp_resource, _DOWNLOAD_DIR
    )


@dagster.asset(partitions_def=_PARTITIONS_DEF)
def motivational_inventory_gzipped(
    motivational_inventory_local: pathlib.Path,
) -> pathlib.Path:
    """A Motivational inventory file gzipped."""
    with_csv_extension = motivational_inventory_local.with_suffix(".csv")
    motivational_inventory_local.rename(with_csv_extension)
    return utils.gzip_file(with_csv_extension)


@dagster.asset(partitions_def=_PARTITIONS_DEF)
def motivational_inventory_in_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    motivational_inventory_gzipped: pathlib.Path,
) -> None:
    """A Motivational inventory file in an S3 bucket."""
    partition_def = _build_partition_def(context)
    utils.upload_file_to_s3(
        s3_resource,
        partition_def,
        motivational_inventory_gzipped,
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_PARTITIONS_DEF,
    deps=[motivational_inventory_in_s3_bucket],
)
def motivational_inventory_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """A Motivational inventory file's contents in a Snowflake table."""
    partition_def = _build_partition_def(context)
    file_name = _form_file_name(context)
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, DATA_SET_DEF, connection
        )
        snowflake_client.copy_file_into_table(file_name, partition_def)


def _build_partition_def(
    context: dagster.AssetExecutionContext,
) -> _PartitionDef:
    """Builds a partition definition for Motivational inventory assets."""
    date_str = context.partition_key.keys_by_dimension[DATE]
    merchant_id_str = context.partition_key.keys_by_dimension[MERCHANT_ID]
    return _PartitionDef(
        data_set_def=DATA_SET_DEF,
        date=datetime.date.fromisoformat(date_str),
        merchant_id=int(merchant_id_str),
    )


def _form_file_name(context: dagster.AssetExecutionContext) -> str:
    """Forms a Motivational inventory file name."""
    date_str = context.partition_key.keys_by_dimension[DATE]
    merchant_id_str = context.partition_key.keys_by_dimension[MERCHANT_ID]
    mashed_date = date_str.replace("-", "")
    return _FILE_NAME_TEMPLATE.substitute(
        merchant_id=merchant_id_str, hyphen_free_date=mashed_date
    )
