"""This is the main PLM asset module."""

import pathlib
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import asset_config, constants, division, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.plm import _constants

_DOWNLOAD_DIR: Final = pathlib.Path("./tmp_plm")


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(
    compute_kind=constants.SFTP, partitions_def=_constants.PARTITIONS_DEF
)
def plm_local(
    context: dagster.AssetExecutionContext,
    config: asset_config.FileFeedConfig,
    plm_sftp_resource: sftp.Resource,
) -> pathlib.Path:
    """A raw PLM file on the local file system."""
    file_path = pathlib.Path(config.file_path)
    return utils.download_file_from_sftp(
        context, file_path, plm_sftp_resource, _DOWNLOAD_DIR
    )


@dagster.asset(partitions_def=_constants.PARTITIONS_DEF)
def plm_gzipped(plm_local: pathlib.Path) -> pathlib.Path:
    """A PLM file gzipped."""
    return utils.gzip_file(plm_local)


@dagster.asset(
    compute_kind=constants.S3, partitions_def=_constants.PARTITIONS_DEF
)
def plm_in_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    plm_gzipped: pathlib.Path,
) -> None:
    """A PLM file in an S3 bucket."""
    data_set_def = _define_data_set(context.partition_key)
    utils.upload_file_to_s3(s3_resource, data_set_def, plm_gzipped)


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_constants.PARTITIONS_DEF,
    deps=[plm_in_s3_bucket],
)
def plm_snowflake_table(
    context: dagster.AssetExecutionContext,
    config: asset_config.FileFeedConfig,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """A PLM file's contents in a Snowflake table."""
    the_data_set_def = _define_data_set(context.partition_key)
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, the_data_set_def, connection
        )
        file_path = pathlib.Path(config.file_path)
        snowflake_client.copy_file_into_table(file_path.name)


def _define_data_set(data_set_name: str) -> division.UnpartitionedDataSetDef:
    """Defines a PLM data set."""
    return division.UnpartitionedDataSetDef(
        _constants.PLM,
        data_set_name,
    )
