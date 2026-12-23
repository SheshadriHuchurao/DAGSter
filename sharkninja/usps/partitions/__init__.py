"""In this module are partitions for downloading files from the USPS SFTP
and uploading them to S3."""

from dagster import DynamicPartitionsDefinition

files_dynamic_partition = DynamicPartitionsDefinition(name="usps-files")
