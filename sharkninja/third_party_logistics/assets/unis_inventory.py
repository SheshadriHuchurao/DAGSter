"""This module contains UNIS inventory assets."""

import pathlib
import string
from typing import Final

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, partition_utils, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.third_party_logistics import _constants

# The data set is named "unis_inventory_2" because a deprecated Dagster
# pipeline
# <https://github.com/SN-DATA/DAGSTER/blob/e2db1e4d28d1bc2c2da6fe4ea31aa38f866327c2/Models/ThirdPartyLogisticsETL/sftp_configs.py#L15-L32>
# populates the Snowflake table "unis_inventory".
DATA_SET_DEF: Final = division.PartitionedDataSetDef(
    _constants.THIRD_PARTY_LOGISTICS,
    "unis_inventory_2",
)
INITIAL_SFTP_DIRECTORY: Final = pathlib.Path("/Inventory")
_ARCHIVE_SFTP_DIRECTORY: Final = pathlib.Path(
    "/Archive"
) / INITIAL_SFTP_DIRECTORY.relative_to("/")
_PARTITIONS_DEF: Final = dagster.DailyPartitionsDefinition(
    # Setting `end_offset=1` allows the file having the current date in its name
    # to be collected.
    start_date="2025-07-01",
    end_offset=1,
)
_FILE_NAME_TEMPLATE: Final = string.Template(
    "shark_ninja_daily_inventory_report_${date}_.xlsx"
)
_DOWNLOAD_DIR: Final = pathlib.Path("./tmp_unis")


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(
    compute_kind=constants.SFTP,
    partitions_def=_PARTITIONS_DEF,
    retry_policy=dagster.RetryPolicy(
        max_retries=2,
        delay=constants.FIFTEEN_MINUTES,
    ),
)
def unis_inventory_archived(
    context: dagster.AssetExecutionContext,
    unis_sftp_resource: sftp.Resource,
) -> pathlib.Path:
    """A UNIS inventory file archived on the SFTP server."""
    file_name = _FILE_NAME_TEMPLATE.substitute(date=context.partition_key)
    try:
        archived_path = sftp.archive(
            context.log,
            unis_sftp_resource,
            file_name,
            INITIAL_SFTP_DIRECTORY,
            _ARCHIVE_SFTP_DIRECTORY,
        )
    except OSError as error:
        context.log.error(
            f"Failed to archive `{file_name}` with error:\n\n{error}"
        )
        raise
    return archived_path


@dagster.asset(
    compute_kind=constants.SFTP,
    partitions_def=_PARTITIONS_DEF,
    ins={"file_path": dagster.AssetIn("unis_inventory_archived")},
)
def unis_inventory_local(
    context: dagster.AssetExecutionContext,
    unis_sftp_resource: sftp.Resource,
    file_path: pathlib.Path,
) -> pathlib.Path:
    """A raw UNIS inventory file on the local file system."""
    return utils.download_file_from_sftp(
        context, file_path, unis_sftp_resource, _DOWNLOAD_DIR
    )


@dagster.asset(partitions_def=_PARTITIONS_DEF)
def unis_inventory_gzipped(
    context: dagster.AssetExecutionContext, unis_inventory_local: pathlib.Path
) -> pathlib.Path:
    """A UNIS inventory gzipped CSV file on the local file system."""
    context.log.debug(f"Converting `{unis_inventory_local}` to CSV")
    excel_df = pd.read_excel(
        unis_inventory_local,
        sheet_name="data",
    )
    csv_path = unis_inventory_local.with_suffix(division.COMPRESSED_CSV)
    excel_df.to_csv(csv_path, index=False, compression="gzip")
    return csv_path


@dagster.asset(compute_kind=constants.S3, partitions_def=_PARTITIONS_DEF)
def unis_inventory_in_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    unis_inventory_gzipped: pathlib.Path,
) -> None:
    """A UNIS inventory file in an S3 bucket."""
    partition_def = partition_utils.build_partition_def(
        DATA_SET_DEF, context.partition_key
    )
    utils.upload_file_to_s3(
        s3_resource,
        partition_def,
        unis_inventory_gzipped,
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_PARTITIONS_DEF,
    deps=[unis_inventory_in_s3_bucket],
)
def unis_inventory_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """A UNIS inventory file's contents in a Snowflake table."""
    partition_def = partition_utils.build_partition_def(
        DATA_SET_DEF, context.partition_key
    )
    file_name = _FILE_NAME_TEMPLATE.substitute(date=context.partition_key)
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, DATA_SET_DEF, connection
        )
        snowflake_client.copy_file_into_table(file_name, partition_def)
