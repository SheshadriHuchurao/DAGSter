"""Shared low-level transfer helpers for APAC SFTP ETL."""

import os
import tempfile
from dataclasses import dataclass
from typing import Any, Callable, Optional

import paramiko
from dagster_aws.s3 import S3Resource

from dagster import AssetExecutionContext


@dataclass(frozen=True)
class TransferRetryConfig:
    """Retry and connection settings for SFTP downloads."""

    chunk_size: int
    max_retries: int
    keepalive_interval: int
    sftp_timeout: int


@dataclass(frozen=True)
class SftpTransferResources:
    """Resources required to transfer files from SFTP to S3."""

    sftp_client: Any
    sftp_resource: Any
    s3_resource: S3Resource
    bucket: str


@dataclass(frozen=True)
class SftpBatchUploadConfig:
    """Configuration for batch upload paths and S3 key generation."""

    sftp_folder: str
    s3_key_fn: Callable[[str], str]


@dataclass(frozen=True)
class _RemoteFileMetadata:
    """Best-effort metadata captured from SFTP stat."""

    total_size: int
    file_mode: Optional[int]
    file_uid: Optional[int]
    file_gid: Optional[int]


@dataclass(frozen=True)
class _DownloadErrorDetails:
    """Context used when logging a failed download attempt."""

    err: BaseException
    attempt: int
    remote_path: str
    downloaded_now: int
    metadata: _RemoteFileMetadata
    max_retries: int


@dataclass(frozen=True)
class _DownloadRuntime:
    """Immutable runtime context for one temp-file download session."""

    remote_path: str
    temp_path: str
    context: AssetExecutionContext
    sftp_resource: Any
    retry_config: TransferRetryConfig
    metadata: _RemoteFileMetadata


def remove_temp_file(path: Optional[str]) -> None:
    """Delete a temporary file if it exists, ignoring errors."""
    if path and os.path.exists(path):
        try:
            os.remove(path)
        except OSError:
            pass


def reconnect_sftp_client(current_client: Any, sftp_resource: Any) -> Any:
    """Close and recreate an SFTP client after transfer errors."""
    try:
        current_client.close()
    except (AttributeError, OSError, paramiko.SSHException):
        pass
    return sftp_resource.get_client()


def create_temp_download_path() -> str:
    """Create and return a closed temp file path for download staging."""
    temp_fd, temp_path = tempfile.mkstemp(prefix="sftp_dl_", suffix=".bin")
    os.close(temp_fd)
    return temp_path
