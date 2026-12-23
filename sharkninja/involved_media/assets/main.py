"""Assets for the Involved Media project."""

import pathlib
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import asset_config, constants, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

from .. import _constants

_DOWNLOAD_DIR: Final = pathlib.Path("./tmp_involved_media")

# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(compute_kind=constants.SFTP)
def involved_media_local(
    context: dagster.AssetExecutionContext,
    config: asset_config.FileFeedConfig,
    involved_media_sftp: sftp.Resource,
) -> pathlib.Path:
    """A file downloaded from the Involved Media SFTP site."""
    file_path = pathlib.Path(config.file_path)
    return utils.download_file_from_sftp(
        context, file_path, involved_media_sftp, _DOWNLOAD_DIR
    )


@dagster.asset(compute_kind=constants.S3, deps=[involved_media_local])
def involved_media_in_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    involved_media_local: pathlib.Path,
) -> None:
    """The Involved Media file stored in an S3 bucket."""
    context.log.debug("Uploading %s to S3", involved_media_local.name)
    s3_client = s3_resource.get_client()
    key = str(_constants.DATA_SET_DEF.path)
    s3_client.delete_object(Bucket=constants.BUCKET, Key=key)
    utils.upload_file_to_s3(
        s3_resource, _constants.DATA_SET_DEF, involved_media_local
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[involved_media_in_s3_bucket],
)
def involved_media_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
    involved_media_local: pathlib.Path,
) -> None:
    """The Involved Media file copied into a Snowflake table."""
    with snowflake.get_connection() as connection:
        client = sn_snowflake.Client(
            context.log, s3_resource, _constants.DATA_SET_DEF, connection
        )
        client.create_table_declare_schema()
        client.truncate_table()
        client.copy_file_into_table(involved_media_local.name)
