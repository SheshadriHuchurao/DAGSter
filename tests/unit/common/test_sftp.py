"""In this module are tests for the module `sftp`."""

import errno
import logging
import pathlib
import time
from typing import Callable
from unittest import mock

import paramiko
import pytest

import dagster
from sharkninja.common import sftp
from tests.unit import _utils

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_get_client() -> None:
    """Tests the method `get_client`."""
    a_host = "some server"
    resource = sftp.Resource(
        host=a_host, username="a_user", password="a_password"
    )
    with mock.patch("paramiko.Transport") as mock_transport, mock.patch(
        "paramiko.SFTPClient.from_transport"
    ) as mock_from_transport:
        resource.get_client()
    mock_transport.assert_called_once_with((a_host, sftp._PORT))
    mock_from_transport.assert_called_once_with(mock_transport.return_value)


def test_archive_moves_file() -> None:
    """Tests that `archive` uses posix_rename for an atomic overwrite."""
    logger = mock.Mock()
    sftp_resource = mock.Mock()
    sftp_client = sftp_resource.get_client.return_value
    file_name = "file.csv"
    initial_directory = pathlib.Path("/initial")
    archive_directory = pathlib.Path("/archive")

    result = sftp.archive(
        logger,
        sftp_resource,
        file_name,
        initial_directory,
        archive_directory,
    )

    sftp_resource.get_client.assert_called_once_with()
    sftp_client.posix_rename.assert_called_once_with(
        "/initial/file.csv",
        "/archive/file.csv",
    )
    sftp_client.rename.assert_not_called()
    assert result == archive_directory / file_name


def test_archive_falls_back_to_remove_then_rename_when_posix_unsupported() -> (
    None
):
    """Tests the fallback used on servers without posix-rename (e.g. UNIS).

    paramiko surfaces an unsupported posix-rename@openssh.com extension as an
    OSError whose message is chosen by the server, so the fallback must not
    depend on the message text. Because plain rename will not overwrite, the
    fallback removes any existing destination first, then renames.
    """
    logger = mock.Mock()
    sftp_resource = mock.Mock()
    sftp_client = sftp_resource.get_client.return_value
    sftp_client.posix_rename.side_effect = OSError("Unrecognized extension")
    file_name = "file.csv"
    initial_directory = pathlib.Path("/initial")
    archive_directory = pathlib.Path("/archive")

    result = sftp.archive(
        logger,
        sftp_resource,
        file_name,
        initial_directory,
        archive_directory,
    )

    sftp_client.posix_rename.assert_called_once_with(
        "/initial/file.csv",
        "/archive/file.csv",
    )
    # Existing destination is cleared before the rename.
    sftp_client.remove.assert_called_once_with("/archive/file.csv")
    sftp_client.rename.assert_called_once_with(
        "/initial/file.csv",
        "/archive/file.csv",
    )
    logger.warning.assert_called_once()
    assert result == archive_directory / file_name


def test_archive_fallback_ignores_missing_destination_on_remove() -> None:
    """The fallback proceeds when there is no existing destination to remove."""
    logger = mock.Mock()
    sftp_resource = mock.Mock()
    sftp_client = sftp_resource.get_client.return_value
    sftp_client.posix_rename.side_effect = OSError("Unrecognized extension")
    # No file to remove -> paramiko raises; archive must swallow this.
    sftp_client.remove.side_effect = OSError("No such file")
    file_name = "file.csv"
    initial_directory = pathlib.Path("/initial")
    archive_directory = pathlib.Path("/archive")

    result = sftp.archive(
        logger,
        sftp_resource,
        file_name,
        initial_directory,
        archive_directory,
    )

    sftp_client.remove.assert_called_once_with("/archive/file.csv")
    sftp_client.rename.assert_called_once_with(
        "/initial/file.csv",
        "/archive/file.csv",
    )
    # The swallowed "nothing to remove" case is logged at debug level.
    assert any(
        "No existing destination to remove" in str(call)
        for call in logger.debug.call_args_list
    )
    assert result == archive_directory / file_name


def test_archive_raises_when_posix_rename_and_rename_both_fail() -> None:
    """Tests the edge case where the fallback rename also fails.

    After posix_rename fails and any existing destination is removed, the
    rename can still fail for a real reason (missing source, permissions).
    The archive must raise a single error naming both causes rather than
    silently swallowing either, and chain the underlying rename failure.
    """
    logger = mock.Mock()
    sftp_resource = mock.Mock()
    sftp_client = sftp_resource.get_client.return_value
    posix_error = OSError("Unrecognized extension")
    rename_error = OSError("Unable to rename file or folder")
    sftp_client.posix_rename.side_effect = posix_error
    sftp_client.rename.side_effect = rename_error
    file_name = "file.csv"
    initial_directory = pathlib.Path("/initial")
    archive_directory = pathlib.Path("/archive")

    with pytest.raises(OSError) as exc_info:
        sftp.archive(
            logger,
            sftp_resource,
            file_name,
            initial_directory,
            archive_directory,
        )

    # The destination is still cleared before the (failing) rename.
    sftp_client.remove.assert_called_once_with("/archive/file.csv")
    message = str(exc_info.value)
    # Wrapper phrasing, the paths, and both underlying error messages are all
    # surfaced rather than either cause being swallowed.
    assert "posix_rename failed" in message
    assert "rename fallback also failed" in message
    assert "/initial/file.csv" in message
    assert "/archive/file.csv" in message
    assert "Unrecognized extension" in message
    assert "Unable to rename file or folder" in message
    # The rename failure is chained as the cause, preserving its traceback.
    assert exc_info.value.__cause__ is rename_error


def test_archive_returns_archived_path_when_already_archived() -> None:
    """Tests the retry and backfill case, where the move already happened.

    A run retried after a successful rename, or a backfill over archived
    partitions, finds no source file. Removing the destination first would
    destroy the archived copy and then fail the rename that has no source, so
    the archived path is returned and nothing on the server is touched.
    """
    logger = mock.Mock()
    sftp_resource = mock.Mock()
    sftp_client = sftp_resource.get_client.return_value
    sftp_client.stat.side_effect = _stat_only("/archive/file.csv")
    file_name = "file.csv"
    initial_directory = pathlib.Path("/initial")
    archive_directory = pathlib.Path("/archive")

    result = sftp.archive(
        logger,
        sftp_resource,
        file_name,
        initial_directory,
        archive_directory,
    )

    assert result == archive_directory / file_name
    # Nothing is moved or deleted, on either the atomic or the fallback path.
    sftp_client.remove.assert_not_called()
    sftp_client.rename.assert_not_called()
    sftp_client.posix_rename.assert_not_called()
    logger.info.assert_called_once()


def test_archive_raises_when_file_is_in_neither_directory() -> None:
    """Tests a file absent from both directories.

    An already archived file and a name that never existed both lack a source
    file, so the archived location distinguishes them. With nothing in either
    place there is no move to make and no archived copy to report, which is a
    real failure rather than a repeated attempt.
    """
    logger = mock.Mock()
    sftp_resource = mock.Mock()
    sftp_client = sftp_resource.get_client.return_value
    sftp_client.stat.side_effect = _missing_path_error()
    file_name = "file.csv"
    initial_directory = pathlib.Path("/initial")
    archive_directory = pathlib.Path("/archive")

    with pytest.raises(FileNotFoundError) as exc_info:
        sftp.archive(
            logger,
            sftp_resource,
            file_name,
            initial_directory,
            archive_directory,
        )

    message = str(exc_info.value)
    assert "/initial/file.csv" in message
    assert "/archive" in message
    sftp_client.remove.assert_not_called()
    sftp_client.rename.assert_not_called()
    sftp_client.posix_rename.assert_not_called()


@pytest.mark.parametrize(
    "error",
    [
        IOError(errno.EACCES, "Permission denied"),
        IOError("Garbage packet received"),
    ],
    ids=["permission_denied", "transport_failure"],
)
def test_archive_propagates_a_stat_failure_that_is_not_a_missing_path(
    error: OSError,
) -> None:
    """Tests that only a missing path counts as absence.

    paramiko reports a missing path, a permission failure and a transport
    failure all as `OSError` subclasses. Reading the latter two as absence
    would let a file still in the initial directory be reported as archived
    already, or blame a missing file for a broken connection, so they must
    reach the caller unchanged.
    """
    logger = mock.Mock()
    sftp_resource = mock.Mock()
    sftp_client = sftp_resource.get_client.return_value
    sftp_client.stat.side_effect = error

    with pytest.raises(type(error)) as exc_info:
        sftp.archive(
            logger,
            sftp_resource,
            "file.csv",
            pathlib.Path("/initial"),
            pathlib.Path("/archive"),
        )

    assert exc_info.value is error
    # Nothing is attempted while the state of the file is unknown.
    sftp_client.remove.assert_not_called()
    sftp_client.rename.assert_not_called()
    sftp_client.posix_rename.assert_not_called()


def _stat_only(present: str) -> Callable[[str], mock.Mock]:
    """A `stat` side effect where only `present` exists on the server."""

    def stat(path: str) -> mock.Mock:
        if path != present:
            raise _missing_path_error()
        return mock.Mock()

    return stat


def _missing_path_error() -> OSError:
    """The error paramiko raises for a missing path.

    `SFTPClient._convert_status` raises `IOError(errno.ENOENT, text)` for
    `SFTP_NO_SUCH_FILE`, which Python resolves to `FileNotFoundError`.
    """
    return IOError(errno.ENOENT, "No such file")


def test_close_client_closes_channel_and_transport() -> None:
    """Tests that `close_client` closes both the client and its transport.

    `sftp.Resource.get_client` builds a fresh `paramiko.Transport` per call
    and never closes it; a live `Transport` runs its own I/O thread and is
    not garbage-collectable, leaking a thread and a socket per call.
    """
    sftp_client = mock.Mock()
    transport = mock.Mock()
    sftp_client.get_channel.return_value.get_transport.return_value = transport

    sftp.close_client(logging.getLogger("test"), sftp_client)

    sftp_client.close.assert_called_once()
    transport.close.assert_called_once()


def test_close_client_does_not_raise_when_channel_is_missing() -> None:
    """Tests that a client with no channel is closed without raising."""
    sftp_client = mock.Mock()
    sftp_client.get_channel.return_value = None

    sftp.close_client(logging.getLogger("test"), sftp_client)

    sftp_client.close.assert_called_once()


def test_close_client_swallows_errors_without_masking_the_caller() -> None:
    """Tests that a failure while closing never propagates.

    A `FileNotFoundError` raised by `chdir` (e.g. for a missing directory)
    must reach the caller unchanged; closing must never replace it. The
    exceptions covered are the ones a channel or transport close actually
    raises - anything else is a bug worth surfacing, not swallowing.
    """
    for error in (
        paramiko.SSHException("boom"),
        OSError("socket gone"),
        EOFError(),
    ):
        sftp_client = mock.Mock()
        sftp_client.get_channel.side_effect = error

        sftp.close_client(logging.getLogger("test"), sftp_client)

    # No exception means this passed; nothing further to assert.


def test_list_attr_excludes_subdirectories() -> None:
    """Tests that `list_attr` filters out directory entries.

    `listdir_attr` returns every entry in a directory, subdirectories
    included. If a directory's own `st_mtime` were left in, it could enter
    the sensors' `max(st_mtime)` cursor calculation and push the cursor
    above a genuinely new file's mtime, permanently masking that file.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["file.xlsx"],
        modified_times=[100],
        directory_names=["Archive"],
    )

    file_attributes = sftp.list_attr(
        context.log, resource, pathlib.Path("/some/directory")
    )

    assert [attr.filename for attr in file_attributes] == ["file.xlsx"]


def test_list_attr_returns_all_files_when_no_subdirectories_present() -> None:
    """Tests that `list_attr` is unchanged for a directory with only files."""
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["a.xlsx", "b.xlsx"], modified_times=[100, 200]
    )

    file_attributes = sftp.list_attr(
        context.log, resource, pathlib.Path("/some/directory")
    )

    assert [attr.filename for attr in file_attributes] == ["a.xlsx", "b.xlsx"]


def test_list_attr_includes_symlinked_files() -> None:
    """Tests that `list_attr` keeps a symlinked file rather than dropping it.

    OpenSSH's sftp-server returns `lstat` attributes for `READDIR`, so a
    file reached through a symlink has `S_IFLNK`, not `S_IFREG`. Filtering
    for "is a regular file" (rather than "is not a directory") would drop
    it, permanently masking any delivery through a symlinked watched
    directory - the exact regression this test pins.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["real.xlsx"],
        modified_times=[100],
        symlink_names=["linked.xlsx"],
    )

    file_attributes = sftp.list_attr(
        context.log, resource, pathlib.Path("/some/directory")
    )

    assert {attr.filename for attr in file_attributes} == {
        "real.xlsx",
        "linked.xlsx",
    }


def test_list_attr_includes_files_with_unknown_mode() -> None:
    """Tests that `list_attr` keeps an entry whose `st_mode` is `None`.

    paramiko leaves `st_mode` unset when the server's `READDIR` response
    omits `SSH_FILEXFER_ATTR_PERMISSIONS`. Treating unknown mode as "is a
    directory" (and dropping it) would itself be the permanent-masking
    failure this filter exists to prevent - unknown mode must be treated as
    "not a directory", i.e. kept.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["known.xlsx"],
        modified_times=[100],
        unknown_mode_names=["unknown_mode.xlsx"],
    )

    file_attributes = sftp.list_attr(
        context.log, resource, pathlib.Path("/some/directory")
    )

    assert {attr.filename for attr in file_attributes} == {
        "known.xlsx",
        "unknown_mode.xlsx",
    }


def test_list_attr_excludes_excel_lock_files() -> None:
    """Tests that `list_attr` filters out `~$...` Excel temporary lock files.

    `fnmatch.fnmatch("~$a.xlsx", "*.xlsx")` is `True`, so the glob alone
    cannot tell a lock file apart from a real delivery. Without an explicit
    exclusion, this file would enter the sensors' `max(st_mtime)` cursor
    calculation and could push the cursor above a genuinely new file's
    mtime, permanently masking that delivery.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["a.xlsx", "~$a.xlsx"], modified_times=[100, 200]
    )

    file_attributes = sftp.list_attr(
        context.log,
        resource,
        pathlib.Path("/some/directory"),
        name_pattern="*.xlsx",
    )

    assert [attr.filename for attr in file_attributes] == ["a.xlsx"]


def test_list_attr_filters_by_name_pattern() -> None:
    """Tests that `list_attr` can narrow results to a glob pattern.

    This is what keeps a sensor's cursor calculation in sync with the
    downstream loader's own glob, so a non-matching file in the same
    directory cannot fire an empty run that still advances the cursor.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["a.xlsx", "notes.txt"], modified_times=[100, 200]
    )

    file_attributes = sftp.list_attr(
        context.log,
        resource,
        pathlib.Path("/some/directory"),
        name_pattern="*.xlsx",
    )

    assert [attr.filename for attr in file_attributes] == ["a.xlsx"]


def test_list_attr_excludes_files_younger_than_the_minimum_age() -> None:
    """Tests that `minimum_age_seconds` excludes a file still being uploaded.

    A file whose upload is still in progress must not be read, and must not
    enter a sensor's cursor calculation - a truncated workbook would
    otherwise be loaded and the cursor advanced past it.
    """
    context = dagster.build_sensor_context()
    now = time.time()
    resource = _utils.build_mock_sftp_resource(
        ["settled.xlsx", "still_uploading.xlsx"],
        modified_times=[int(now - 600), int(now)],
    )

    file_attributes = sftp.list_attr(
        context.log,
        resource,
        pathlib.Path("/some/directory"),
        minimum_age_seconds=120,
    )

    assert [attr.filename for attr in file_attributes] == ["settled.xlsx"]


def test_list_attr_keeps_every_file_when_no_minimum_age_is_given() -> None:
    """Tests that omitting `minimum_age_seconds` leaves callers unaffected."""
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["brand_new.xlsx"], modified_times=[int(time.time())]
    )

    file_attributes = sftp.list_attr(
        context.log, resource, pathlib.Path("/some/directory")
    )

    assert [attr.filename for attr in file_attributes] == ["brand_new.xlsx"]


def test_list_attr_keeps_a_file_whose_modified_time_is_unset() -> None:
    """Tests that an unset `st_mtime` is kept rather than aged out.

    Dropping an entry whose age cannot be established would be the
    permanent-masking failure these filters exist to prevent, so unknown is
    treated as safe to keep - the same way an unset `st_mode` is.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["unknown_age.xlsx"], modified_times=[None]
    )

    file_attributes = sftp.list_attr(
        context.log,
        resource,
        pathlib.Path("/some/directory"),
        minimum_age_seconds=120,
    )

    assert [attr.filename for attr in file_attributes] == ["unknown_age.xlsx"]


def test_list_attr_tolerating_missing_directory_forwards_both_filters() -> (
    None
):
    """Tests that the tolerant wrapper forwards its filtering arguments."""
    context = dagster.build_sensor_context()
    now = time.time()
    resource = _utils.build_mock_sftp_resource(
        ["settled.xlsx", "notes.txt", "still_uploading.xlsx"],
        modified_times=[int(now - 600), int(now - 600), int(now)],
    )

    file_attributes = sftp.list_attr_tolerating_missing_directory(
        context.log,
        resource,
        pathlib.Path("/some/directory"),
        name_pattern="*.xlsx",
        minimum_age_seconds=120,
    )

    assert [attr.filename for attr in file_attributes] == ["settled.xlsx"]


def test_archive_closes_the_client_it_opened() -> None:
    """Tests that `archive` closes the transport `get_client` opens.

    `archive` runs once per file in the UNIS and Universal read paths, so
    leaking a `paramiko.Transport` here accumulates a live thread and socket
    per file for the length of a run - the same leak `close_client` exists
    for, in the most frequent caller.
    """
    sftp_client = mock.Mock()
    resource = mock.Mock()
    resource.get_client.return_value = sftp_client

    with mock.patch("sharkninja.common.sftp.close_client") as mock_close:
        sftp.archive(
            logging.getLogger("test"),
            resource,
            "a_file.csv",
            pathlib.Path("/inbound"),
            pathlib.Path("/archive"),
        )

    mock_close.assert_called_once_with(mock.ANY, sftp_client)


def test_archive_closes_the_client_when_the_move_fails() -> None:
    """Tests that a failed archive still closes the connection."""
    sftp_client = mock.Mock()
    sftp_client.stat.side_effect = FileNotFoundError("missing")
    resource = mock.Mock()
    resource.get_client.return_value = sftp_client

    with mock.patch(
        "sharkninja.common.sftp.close_client"
    ) as mock_close, pytest.raises(FileNotFoundError):
        sftp.archive(
            logging.getLogger("test"),
            resource,
            "a_file.csv",
            pathlib.Path("/inbound"),
            pathlib.Path("/archive"),
        )

    mock_close.assert_called_once_with(mock.ANY, sftp_client)


def test_list_attr_logs_what_the_age_gate_excludes() -> None:
    """Tests that a file held back by the age gate is logged with its age.

    The age is this process's clock minus the SFTP server's mtime, so skew
    between the two shifts it. A server running more than the minimum ahead
    would hold a delivery back indefinitely while the older files kept
    loading - invisible unless the ages are logged.
    """
    now = time.time()
    resource = _utils.build_mock_sftp_resource(
        ["settled.xlsx", "still_uploading.xlsx"],
        modified_times=[int(now - 600), int(now - 5)],
    )
    logger = mock.Mock()

    file_attributes = sftp.list_attr(
        logger,
        resource,
        pathlib.Path("/some/directory"),
        minimum_age_seconds=120,
    )

    assert [attr.filename for attr in file_attributes] == ["settled.xlsx"]
    logged = " ".join(str(call) for call in logger.info.call_args_list)
    assert "still_uploading.xlsx" in logged
    assert "younger than 120" in logged
