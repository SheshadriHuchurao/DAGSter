from dagster import asset

from ..constants import _RETAILERS
from ._common import sps_pos_files_s3_to_snowflake, sps_pos_files_sftp_to_s3


@asset(
    name="sps_activity_extended_asset",
    required_resource_keys={"sps_sftp", "new_s3_resource", "snowflake"},
)
def sps_activity_extended_asset(context) -> None:
    """Asset to sync new Extended ACTIVITY files from SFTP into Snowflake via S3."""
    for retailer in _RETAILERS:
        context.log.info(
            f"Processing extended activity files for retailer: {retailer}"
        )
        sps_pos_files_sftp_to_s3(
            context, file_pos_type="ACTIVITY", extended=True, retailer=retailer
        )
        sps_pos_files_s3_to_snowflake(
            context=context,
            file_pos_type="ACTIVITY",
            extended=True,
            retailer=retailer,
        )
