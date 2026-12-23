"""In this module are unit tests for the module `_common`."""

from unittest import mock

from dagster import build_init_resource_context
from sharkninja.usps.assets import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_open_sftp() -> None:
    """Tests method 'open_sftp'"""
    with mock.patch("paramiko.SSHClient") as mock_ssh_client:
        _common.open_sftp(
            hostname="hostname", username="username", password="password"
        )
        mock_ssh_client.assert_called_once()


def test_client() -> None:
    """Tests class 'Client'"""
    with mock.patch(
        "sharkninja.usps.assets._common.open_sftp"
    ) as mock_open_sftp:
        a_host = "some server"
        client = _common.Client(
            host=a_host, username="a_username", password="a_password"
        )
        remote_path = "a/remote/path"
        local_path = "a/local/path"
        init_resource_context = build_init_resource_context()
        client.setup_for_execution(context=init_resource_context)
        client.get(remote_path, local_path)
        client.listdir(remote_path)
        client.stat(local_path)
        mock_open_sftp.assert_called_once_with(
            "some server", "a_username", "a_password"
        )
