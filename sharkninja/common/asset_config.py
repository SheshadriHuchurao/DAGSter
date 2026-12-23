"""This module is for configuring assets."""

import dagster


class FileFeedConfig(dagster.Config):
    """Configuration for a file-based data feed."""

    file_path: str


class SFTPConfig(dagster.Config):
    """Configuration for an SFTP-based dlt load"""

    remote_directory: str
    pattern: str
    header_line: int
    identifier: str
