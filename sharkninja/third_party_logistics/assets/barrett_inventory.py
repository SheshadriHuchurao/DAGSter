"""This module contains Barrett inventory assets."""

import dataclasses
import pathlib
import string
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.third_party_logistics import _common, _constants

# The data set is named "barrett_inventory_2" because a deprecated Dagster
# pipeline
# <https://github.com/SN-DATA/DAGSTER/blob/e2db1e4d28d1bc2c2da6fe4ea31aa38f866327c2/Models/ThirdPartyLogisticsETL/sftp_configs.py#L216-L223>
# populates the Snowflake table "barrett_inventory".
DATA_SET_DEF: Final = division.PartitionedDataSetDef(
    _constants.THIRD_PARTY_LOGISTICS,
    "barrett_inventory_2",
)
INITIAL_SFTP_DIRECTORY: Final = pathlib.Path("/barrett")
_ARCHIVE_SFTP_DIRECTORY: Final = pathlib.Path("/archive/Barrett_Archive")
_FILE_NAME_TEMPLATE: Final = string.Template(
    "2350_InventorySync_${timestamp}.csv"
)
_DOWNLOAD_DIR: Final = pathlib.Path("./tmp_barrett")


@dataclasses.dataclass(frozen=True, kw_only=True)
class _PartitionDef(division.PartitionDef):
    """A partition definition for the Barrett inventory assets."""

    timestamp: str

    def __post_init__(self) -> None:
        path_tail = f"{self.timestamp}{self.extension}"
        path = self.data_set_def.path / path_tail
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "path_relative_to_data_set", path_tail)


@dagster.asset(
    compute_kind=constants.SFTP, partitions_def=_common.barrett_partitions_def
)
def barrett_inventory_archived(
    context: dagster.AssetExecutionContext,
    multiple_sftp_resource: sftp.Resource,
) -> pathlib.Path:
    """A Barrett inventory file archived on the SFTP server."""
    file_name = _FILE_NAME_TEMPLATE.substitute(timestamp=context.partition_key)
    return sftp.archive(
        context.log,
        multiple_sftp_resource,
        file_name,
        INITIAL_SFTP_DIRECTORY,
        _ARCHIVE_SFTP_DIRECTORY,
    )


@dagster.asset(
    compute_kind=constants.SFTP,
    partitions_def=_common.barrett_partitions_def,
    ins={"file_path": dagster.AssetIn("barrett_inventory_archived")},
)
def barrett_inventory_local(
    context: dagster.AssetExecutionContext,
    multiple_sftp_resource: sftp.Resource,
    file_path: pathlib.Path,
) -> pathlib.Path:
    """A raw Barrett inventory file on the local file system."""
    return utils.download_file_from_sftp(
        context, file_path, multiple_sftp_resource, _DOWNLOAD_DIR
    )


@dagster.asset(
    partitions_def=_common.barrett_partitions_def,
    ins={
        "uncompressed_csv_file_path": dagster.AssetIn(
            "barrett_inventory_local"
        )
    },
)
def barrett_inventory_gzipped(
    uncompressed_csv_file_path: pathlib.Path,
) -> pathlib.Path:
    """A Barrett inventory file gzipped."""
    return utils.gzip_file(uncompressed_csv_file_path)


@dagster.asset(
    partitions_def=_common.barrett_partitions_def,
    ins={"gzipped_file_path": dagster.AssetIn("barrett_inventory_gzipped")},
)
def barrett_inventory_in_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    gzipped_file_path: pathlib.Path,
) -> None:
    """A Barrett inventory file in an S3 bucket."""
    partition_def = _build_partition_def(context)
    utils.upload_file_to_s3(
        s3_resource,
        partition_def,
        gzipped_file_path,
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_common.barrett_partitions_def,
    deps=[barrett_inventory_in_s3_bucket],
)
def barrett_inventory_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """A Barrett inventory file's contents in a Snowflake table."""
    partition_def = _build_partition_def(context)
    file_name = _FILE_NAME_TEMPLATE.substitute(timestamp=context.partition_key)
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, DATA_SET_DEF, connection
        )
        snowflake_client.copy_file_into_table(file_name, partition_def)


def _build_partition_def(
    context: dagster.AssetExecutionContext,
) -> _PartitionDef:
    """Builds a partition definition for Barrett inventory assets."""
    return _PartitionDef(
        data_set_def=DATA_SET_DEF, timestamp=context.partition_key
    )
