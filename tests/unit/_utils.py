"""In this module is a unit test utility."""

import stat
from typing import Optional, Self
from unittest import mock


class SQLStatementExtractor:
    """Extracts SQL statements from a mock Snowflake connection."""

    def __init__(self, mock_connection: mock.Mock) -> None:
        self._call_args_list = mock_connection.execute_stream.call_args_list

    @classmethod
    def from_mock_db_resource(cls, mock_db_resource: mock.Mock) -> Self:
        """Creates an instance of this class."""
        connection = (
            mock_db_resource.get_connection.return_value.__enter__.return_value
        )
        return cls(connection)

    def get(self, index: int) -> str:
        """Gets the SQL statement at the provided index."""
        raw = self._call_args_list[index][0][0]
        return raw.read()


def build_mock_sftp_resource(
    file_names: list[str],
    modified_times: Optional[list[Optional[int]]] = None,
    directory_names: Optional[list[str]] = None,
    symlink_names: Optional[list[str]] = None,
    unknown_mode_names: Optional[list[str]] = None,
) -> mock.Mock:
    """Returns a mocked SFTP resource with predetermined file names.

    Args:
        file_names: Names returned by `listdir`.
        modified_times: Modification times paired with `file_names` and
            returned as attributes by `listdir_attr`. Defaults to a
            monotonically increasing sequence. An entry may be `None`,
            mirroring what paramiko leaves unset when the server's
            `READDIR` response omits `SSH_FILEXFER_ATTR_MODIFYTIME`.
        directory_names: Additional entries returned by both `listdir` and
            `listdir_attr` with a directory `st_mode`, so tests can assert
            they are filtered out by `_list_attr`. Real SFTP servers'
            `listdir` and `listdir_attr` both enumerate the same directory
            entries - a plain name list versus one with attributes attached
            - so a subdirectory appears in both, and `listdir` callers (like
            `_list_dir`) must tolerate it just as `_list_attr` callers do.
        symlink_names: Additional entries returned by both `listdir` and
            `listdir_attr` with a symlink `st_mode` (`S_IFLNK`), mirroring
            what OpenSSH's sftp-server returns for a symlinked file under
            `READDIR` (`lstat` attributes, not the target's).
        unknown_mode_names: Additional entries returned by both `listdir`
            and `listdir_attr` with `st_mode=None`, mirroring what paramiko
            leaves unset when the server's `READDIR` response omits
            `SSH_FILEXFER_ATTR_PERMISSIONS`.
    """
    sftp_client = mock.Mock()
    sftp_client.listdir.return_value = (
        file_names
        + (directory_names or [])
        + (symlink_names or [])
        + (unknown_mode_names or [])
    )
    sftp_client.chdir.return_value = None
    times = (
        modified_times
        if modified_times is not None
        else list(range(1, len(file_names) + 1))
    )
    file_attrs = [
        mock.Mock(
            filename=name, st_mtime=st_mtime, st_mode=stat.S_IFREG | 0o644
        )
        for name, st_mtime in zip(file_names, times)
    ]
    directory_attrs = [
        mock.Mock(filename=name, st_mtime=None, st_mode=stat.S_IFDIR | 0o755)
        for name in (directory_names or [])
    ]
    symlink_attrs = [
        mock.Mock(filename=name, st_mtime=999, st_mode=stat.S_IFLNK | 0o777)
        for name in (symlink_names or [])
    ]
    unknown_mode_attrs = [
        mock.Mock(filename=name, st_mtime=999, st_mode=None)
        for name in (unknown_mode_names or [])
    ]
    sftp_client.listdir_attr.return_value = (
        file_attrs + directory_attrs + symlink_attrs + unknown_mode_attrs
    )
    resource = mock.Mock()
    resource.get_client.return_value = sftp_client
    return resource
