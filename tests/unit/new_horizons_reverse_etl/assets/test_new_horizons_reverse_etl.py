"""Unit tests for the new_horizons_reverse_etl asset."""

# pylint: disable=redefined-outer-name
# pylint: disable=unused-argument

from io import BytesIO
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.new_horizons_reverse_etl.assets.new_horizons_reverse_etl import (
    NewHorizonsReverseETL,
    new_horizons_reverse_etl,
)


@pytest.fixture
def mock_env_vars(monkeypatch):
    """Fixture to mock environment variables."""
    monkeypatch.setenv("SN_SFTP_HOST", "sftp.example.com")
    monkeypatch.setenv("SN_SFTP_NH_USER", "test_user")
    monkeypatch.setenv("SN_SFTP_NH_PW", "test_password")


@pytest.fixture
def mock_smart_open():
    """Fixture to mock smart_open for S3 file reading."""
    with patch(
        "sharkninja.new_horizons_reverse_etl.assets.new_horizons_reverse_etl.smart_open"
    ) as mock_smart_open:
        mock_s3_file = BytesIO(b"Test file content")
        mock_smart_open.return_value.__enter__.return_value = mock_s3_file
        yield mock_smart_open


@pytest.fixture
def mock_paramiko():
    """Fixture to mock paramiko SSH client and SFTP operations."""
    with patch(
        "sharkninja.new_horizons_reverse_etl.assets.new_horizons_reverse_etl.paramiko.SSHClient"
    ) as mock_ssh_client:
        mock_ssh = MagicMock()
        mock_sftp = MagicMock()
        mock_ssh_client.return_value = mock_ssh
        mock_ssh.open_sftp.return_value = mock_sftp
        mock_sftp_file = MagicMock()
        mock_sftp.open.return_value.__enter__.return_value = mock_sftp_file
        yield mock_ssh_client, mock_ssh, mock_sftp, mock_sftp_file


def test_new_horizons_reverse_etl(
    mock_env_vars, mock_smart_open, mock_paramiko
):
    """Test the new_horizons_reverse_etl asset function using pytest."""
    mock_ssh_client, mock_ssh, mock_sftp, mock_sftp_file = mock_paramiko

    config = NewHorizonsReverseETL(
        bucket="test-bucket",
        key="test/key/file.txt",
        filename="file.txt",
        sftp_destination="/remote/path",
    )

    new_horizons_reverse_etl(config)

    mock_smart_open.assert_called_once_with(
        "s3://test-bucket/test/key/file.txt", "rb"
    )

    mock_ssh_client.assert_called_once()
    mock_ssh.set_missing_host_key_policy.assert_called_once()
    mock_ssh.connect.assert_called_once_with(
        hostname="sftp.example.com",
        port=22,
        username="test_user",
        password="test_password",
    )
    mock_ssh.open_sftp.assert_called_once()

    expected_remote_path = "/remote/path/file.zip"
    mock_sftp.open.assert_called_once_with(expected_remote_path, "wb")

    assert mock_sftp_file.write.called
