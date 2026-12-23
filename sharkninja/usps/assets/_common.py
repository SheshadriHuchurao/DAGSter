"""This module is for general-purpose classes and functions used for usps sftp integration"""

import paramiko
from pydantic import PrivateAttr

from dagster import ConfigurableResource, InitResourceContext


def open_sftp(hostname, username, password) -> paramiko.SFTPClient:
    """opens a paramiko sftp client"""
    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    ssh.connect(hostname=hostname, username=username, password=password)
    return ssh.open_sftp()


class Client(ConfigurableResource):
    """An SFTP client."""

    host: str
    username: str
    password: str

    _sftp_client: paramiko.SFTPClient = PrivateAttr()

    def setup_for_execution(self, context: InitResourceContext) -> None:
        """setup sftp client in private attribute"""
        print(context)
        self._sftp_client: paramiko.SFTPClient = open_sftp(
            self.host, self.username, self.password
        )

    def get(
        self,
        remote_path: str,
        local_path: str,
        max_concurrent_prefetch_requests: int | None = None,
    ):
        """get method passthrough"""
        return self._sftp_client.get(
            remotepath=remote_path,
            localpath=local_path,
            max_concurrent_prefetch_requests=max_concurrent_prefetch_requests,
        )

    def listdir(self, remote_dir: str):
        """listdir method passthrough"""
        return self._sftp_client.listdir(remote_dir)

    def stat(self, file: str):
        """stat method passthrough"""
        return self._sftp_client.stat(file)
