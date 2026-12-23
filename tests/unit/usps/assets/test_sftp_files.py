"""In this module are unit tests for the module `sftp_files`."""

import os
from unittest import mock

from dagster_aws import s3

from dagster import build_asset_context
from sharkninja.usps import _constants
from sharkninja.usps.assets import _common, sftp_files
from sharkninja.usps.sensors import SFTPConfig

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_sftp_download() -> None:
    """Tests method 'sftp_download'"""
    with mock.patch("sharkninja.usps.assets._common.Client") as mock_client:
        a_host = "some server"
        client = _common.Client(
            host=a_host, username="a_username", password="a_password"
        )
        filepath: str = "a/path/file.txt"
        sftp_config = SFTPConfig(filepath=filepath)
        asset_exec_context = build_asset_context(partition_key="file.txt")
        # sftp_config.filepath = filepath
        # assert type(sftp_config.filepath) is str
        dl_dest = os.path.join(
            _constants.SFTP_DUMP_DIR, os.path.basename(filepath)
        )
        assert isinstance(sftp_config, SFTPConfig)
        assert isinstance(sftp_config.filepath, str)
        sftp_files.sftp_download(
            context=asset_exec_context,
            config=sftp_config,
            usps_sftp_client=client,
        )
        mock_client.return_value.get.assert_called_once_with(
            filepath, dl_dest, max_concurrent_prefetch_requests=64
        )


def test_aws_upload() -> None:
    """Tests method 'aws_upload'"""
    with mock.patch("dagster_aws.s3.S3Resource") as mock_s3_resource:
        s3_resource = s3.S3Resource(
            region_name="us-east-2",
            aws_access_key_id="AWS_ACCESS_KEY_ID",
            aws_secret_access_key="AWS_SECRET_ACCESS_KEY",
        )
        asset_exec_context = build_asset_context(partition_key="file.txt")
        # sftp_config.filepath = filepath
        # assert type(sftp_config.filepath) is str
        sftp_files.aws_upload(
            context=asset_exec_context,
            s3_resource=s3_resource,
        )
        mock_s3_resource.return_value.get_client.assert_called_once()
