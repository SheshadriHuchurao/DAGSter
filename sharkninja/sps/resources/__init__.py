"""This module defines resources for use in the SPS SFTP to Snowflake pipeline."""

import os

import paramiko

from dagster import EnvVar, resource


class SPS_SFTPClientWrapper:  # pylint: disable=C0103
    """
    Wrapper to expose a persistent Paramiko SFTP client via get_client().
    """

    def __init__(self, client, transport):
        """Initialize the SFTP client wrapper."""
        self._client = client
        self._transport = transport

    def get_client(self):
        """
        Returns the SFTP client.
        This allows for persistent connections to be reused across multiple operations.
        """
        return self._client

    def close(self):
        """
        Closes the SFTP client and transport.
        This should be called when the resource is no longer needed to free up resources.
        """
        try:
            self._client.close()
            self._transport.close()
        except (
            paramiko.SSHException
        ) as e:  # Catch specific Paramiko-related errors
            print(
                f"Error while closing SFTP client or transport: {e}"
            )  # Log the error


@resource
def sps_sftp_resource(
    init_context,  # pylint: disable=W0613
) -> SPS_SFTPClientWrapper:
    """
    Dagster resource that connects to an SFTP Server using Paramiko.

    Expects the following environment variables:
        - SPS_SFTP_HOST
        - SPS_SFTP_PORT (optional, defaults to 10022)
        - SPS_SFTP_USERNAME
        - SPS_SFTP_PASSWORD
    """

    host = EnvVar("SPS_SFTP_HOST").get_value()

    port_str = EnvVar("SPS_SFTP_PORT").get_value()
    port = int(port_str) if port_str is not None else 10022

    username = EnvVar("SPS_SFTP_USERNAME").get_value()
    password = EnvVar("SPS_SFTP_PASSWORD").get_value()

    if not host or not username:
        raise ValueError(
            "SPS_SFTP_HOST and SPS_SFTP_USERNAME must be set in environment variables."
        )

    # Establish Paramiko SSHClient with host key verification

    ssh_client = paramiko.SSHClient()
    ssh_client.load_system_host_keys()
    ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    if not password:
        raise ValueError(
            "SPS_SFTP_PASSWORD must be set in environment variables."
        )

    ssh_client.connect(
        hostname=host, port=port, username=username, password=password
    )

    # Create SFTP client
    client = ssh_client.open_sftp()

    return SPS_SFTPClientWrapper(client, ssh_client)
