from dagster import asset

from ._common import sps_pos_files_s3_to_snowflake, sps_pos_files_sftp_to_s3


@asset(
    name="sps_location_base_asset",
    required_resource_keys={"sps_sftp", "new_s3_resource", "snowflake"},
)
def sps_location_base_asset(context) -> None:
    """Asset to sync new Base LOCATION files from SFTP into Snowflake via S3."""
    sps_pos_files_sftp_to_s3(context, file_pos_type="LOCATION", extended=False)
    sps_pos_files_s3_to_snowflake(
        context=context, file_pos_type="LOCATION", extended=False
    )
