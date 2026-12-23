"""In this module is an object which contains shared Dagster assets."""

from dagster_aws import s3

from dagster import AssetExecutionContext, asset
from sharkninja.common import constants, env_id

from .. import _constants
from ..partitions import files_dynamic_partition
from ..sensors import SFTPConfig
from . import _common

s3_path = env_id.path / "data" / "usps"


@asset(
    group_name=_constants.GROUP_NAME, partitions_def=files_dynamic_partition
)
def sftp_download(
    context: AssetExecutionContext,
    config: SFTPConfig,
    usps_sftp_client: _common.Client,
):
    """Downloads the specified file from the USPS SFTP"""

    filename = context.partition_key
    _constants.SFTP_DUMP_DIR.mkdir(exist_ok=True)
    dl_dest = _constants.SFTP_DUMP_DIR / filename

    usps_sftp_client.get(
        config.filepath, str(dl_dest), max_concurrent_prefetch_requests=64
    )
    # context.log.info(
    #     f"Successfully downloaded file {config.filepath} to {dl_dest}."
    # )
    # return open(file=dl_dest, mode="rb").read()


@asset(
    group_name=_constants.GROUP_NAME,
    deps=["sftp_download"],
    partitions_def=files_dynamic_partition,
)
def aws_upload(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
):
    """Uploads a local file into AWS S3 in the sn-snowflake/data/usps directory"""

    filename = context.partition_key

    s3_client = s3_resource.get_client()
    s3_client.upload_file(
        str(_constants.SFTP_DUMP_DIR / filename),
        constants.BUCKET,
        str(s3_path / filename),
    )
    # context.log.info(
    #     f"Uploaded file {filename} to {constants.BUCKET}/{str(s3_path)}"
    # )
