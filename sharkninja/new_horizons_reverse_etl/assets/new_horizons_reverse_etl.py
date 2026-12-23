"""Module for New Horizons Reverse ETL asset."""

# pylint: disable=line-too-long

import os
import zipfile
from io import BytesIO

import paramiko
from smart_open import open as smart_open

from dagster import Config, asset

from ..constants import GROUP_NAME, PORT


class NewHorizonsReverseETL(Config):
    """Configuration for New Horizons Reverse ETL asset."""

    bucket: str
    key: str
    filename: str
    sftp_destination: str


@asset(group_name=GROUP_NAME)
def new_horizons_reverse_etl(config: NewHorizonsReverseETL) -> None:
    """Asset function to transfer file from S3 to SFTP server."""

    remote_filename = config.filename
    remote_zip_name = f"{remote_filename.split('.')[0]}.zip"
    remote_path = f"{config.sftp_destination}/{remote_zip_name}"

    host = os.getenv("SN_SFTP_HOST")
    if host is None:
        raise ValueError("Environment variable 'SN_SFTP_HOST' is not set.")

    username = os.getenv("SN_SFTP_NH_USER")
    if username is None:
        raise ValueError("Environment variable 'SN_SFTP_NH_USER' is not set.")

    password = os.getenv("SN_SFTP_NH_PW")
    if password is None:
        raise ValueError("Environment variable 'SN_SFTP_NH_PW' is not set.")

    try:
        with smart_open(f"s3://{config.bucket}/{config.key}", "rb") as s3_file:
            zip_buffer = BytesIO()
            with zipfile.ZipFile(
                zip_buffer, "w", zipfile.ZIP_DEFLATED
            ) as zip_file:
                zip_file.writestr(remote_filename, s3_file.read())

            zip_buffer.seek(0)

            ssh = paramiko.SSHClient()
            ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh.connect(
                hostname=host, port=PORT, username=username, password=password  # type: ignore[arg-type]
            )
            sftp = ssh.open_sftp()

            with sftp.open(remote_path, "wb") as sftp_file:
                sftp_file.write(zip_buffer.read())
    finally:
        sftp.close()
        ssh.close()
