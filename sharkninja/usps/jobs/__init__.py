"""In this module are jobs for downloading files from the USPS SFTP and uploading them to S3."""

# pylint: disable=assignment-from-no-return

from dagster import AssetSelection, define_asset_job

from ..partitions import files_dynamic_partition

usps_triggered_job = define_asset_job(
    name="usps_triggered_job",
    partitions_def=files_dynamic_partition,
    selection=AssetSelection.assets("sftp_download", "aws_upload"),
)
