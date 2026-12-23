"""This module contains Dagster assets."""

import os
import pathlib
from typing import Final

from dagster_aws import s3

import dagster
from sharkninja.common import constants, env_id, sftp, utils
from sharkninja.emea_pos import _common, _constants

_DOWNLOAD_DIR: Final = pathlib.Path("./tmp_emea_pos")


@dagster.asset(
    compute_kind=constants.SFTP,
    partitions_def=_common.partitions_def,
)
def emea_pos_local(
    context: dagster.AssetExecutionContext,
    emea_pos_sftp_resource: sftp.Resource,
) -> pathlib.Path:
    """An EMEA POS file on the local file system."""
    file_path = pathlib.Path(context.partition_key)
    return utils.download_file_from_sftp(
        context, file_path, emea_pos_sftp_resource, _DOWNLOAD_DIR
    )


@dagster.asset(
    compute_kind=constants.S3,
    partitions_def=_common.partitions_def,
    ins={
        "file_path": dagster.AssetIn("emea_pos_local"),
    },
)
def emea_pos_in_s3_bucket(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
    file_path: pathlib.Path,
) -> None:
    """An EMEA POS file in an S3 bucket."""
    s3_client = new_s3_resource.get_client()
    bucket = os.environ["EMEA_POS_S3_BUCKET"]
    prefix = context.partition_key.split("_")[0]
    folder = _constants.PREFIX_TO_FOLDER[prefix]
    cleaned_file_name = context.partition_key.replace(
        "_$[SOURCE_FILENAME]", ""
    )
    key = f"raw/{folder}/edi/{cleaned_file_name}"
    context.log.info(f"Uploading file `{file_path}` to `s3://{bucket}/{key}`")
    s3_client.upload_file(str(file_path), bucket, key)


@dagster.asset(
    compute_kind=constants.SFTP,
    partitions_def=_common.partitions_def,
    deps=[emea_pos_in_s3_bucket],
    # The sensor's run key is the file name, so a run it has already
    # requested is never requested again whatever its outcome. Without
    # retries a transient SFTP failure would leave the file in the drop
    # directory for good. Retrying is safe because `sftp.archive` returns the
    # archived path for a file a previous attempt already moved.
    retry_policy=dagster.RetryPolicy(
        max_retries=2,
        delay=constants.FIFTEEN_MINUTES,
    ),
)
def emea_pos_archived(
    context: dagster.AssetExecutionContext,
    emea_pos_sftp_resource: sftp.Resource,
) -> None:
    """An EMEA POS file archived on the SFTP server.

    Moving the file out of the drop directory once it is in S3 keeps that
    directory holding only unprocessed files, so the sensor has a small,
    honest listing to work from in every deployment.

    Only the production deployment moves files. Every deployment reads the
    same SFTP server, so a branch deployment that archived would take the file
    out of the directory production polls before production had ingested it,
    losing the retailer's delivery. Elsewhere the move is logged rather than
    performed, which exercises the surrounding logic without touching the
    server.

    A partition materialized again finds its file gone from the drop
    directory. `sftp.archive` reports the archived path for that rather than
    moving anything, so a retry settles instead of failing.
    """
    file_name = context.partition_key
    source_path = _constants.SFTP_DIRECTORY / file_name
    archived_path = _constants.ARCHIVE_SFTP_DIRECTORY / file_name
    if env_id.environment != env_id.Environment.PROD:
        context.log.info(
            f"The environment is `{env_id.environment}`, so no file is moved. "
            f"In `{env_id.Environment.PROD}` this would move `{source_path}` "
            f"to `{archived_path}`."
        )
        return
    sftp.archive(
        context.log,
        emea_pos_sftp_resource,
        file_name,
        _constants.SFTP_DIRECTORY,
        _constants.ARCHIVE_SFTP_DIRECTORY,
    )
