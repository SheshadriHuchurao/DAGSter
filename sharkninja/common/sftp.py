"""This module is for fetching data using SFTP."""

import fnmatch
import logging
import pathlib
import stat
import time
from typing import Final, Optional

import dlt
import paramiko
from dlt.extract.resource import DltResource
from dlt.sources.credentials import SFTPCredentials
from dlt.sources.filesystem import filesystem

import dagster
from sharkninja.common.asset_config import SFTPConfig

_PORT: Final = 22

# Excel/Office marks a file as open-for-editing by writing a sibling
# temporary lock file whose name is the original name prefixed with `~$`
# (e.g. `~$Book.xlsx`). `fnmatch.fnmatch("~$Book.xlsx", "*.xlsx")` is
# `True`, so a glob alone cannot tell a lock file apart from a real
# delivery: it would become a sensor's newest entry, firing an empty run
# and advancing the cursor past a genuinely new delivery with an older
# mtime, which then waits silently for the daily backstop schedule.
EXCEL_LOCK_FILE_PREFIX: Final = "~$"


class Resource(dagster.ConfigurableResource):
    """An SFTP resource."""

    host: str
    username: str
    password: str

    def get_client(self) -> paramiko.SFTPClient:
        """Returns an SFTP client.

        Documentation for the SFTP client is at
        `https://docs.paramiko.org/en/stable/api/sftp.html`.
        """
        transport = paramiko.Transport((self.host, _PORT))
        transport.connect(username=self.username, password=self.password)
        client = paramiko.SFTPClient.from_transport(transport)
        assert client
        return client


def get_sftp_files_with_dlt(
    sftp_host: str,
    config: SFTPConfig,
    credentials: SFTPCredentials,
    logger: logging.Logger,
) -> DltResource:
    """A function to get a DltResource of SFTP files."""
    bucket_url = f"sftp://{sftp_host}//{config.remote_directory}"
    logger.info(f"Searching for new files at bucket url {bucket_url}")
    # pylint: disable=no-member
    files = filesystem(
        bucket_url=bucket_url,
        credentials=credentials,
        file_glob=config.pattern,
        incremental=dlt.sources.incremental("modification_date"),
    ).with_name(f"files__{config.identifier}")
    # pylint: enable=no-member

    return files


def archive(
    logger: logging.Logger,
    sftp_resource: Resource,
    file_name: str,
    initial_directory: pathlib.Path,
    archive_directory: pathlib.Path,
) -> pathlib.Path:
    """Moves a file on the SFTP server to an archive directory, overwriting.

    A re-delivered filename may already exist in the archive, and plain
    ``rename`` will not overwrite. Tries ``posix_rename`` (atomic overwrite),
    then falls back to removing any existing destination and renaming - the
    UNIS server lacks the ``posix-rename@openssh.com`` extension.

    A file absent from ``initial_directory`` but present in
    ``archive_directory`` was moved by an earlier attempt, so its archived
    path is returned and nothing is touched. Retries and backfills reach this
    case, and without the check the fallback would remove the archived file
    and then fail the rename that has no source, destroying the only copy.

    Args:
        logger: Logger used for debug logging.
        sftp_resource: Resource used to obtain an SFTP client.
        file_name: The name of the file to be archived.
        initial_directory: The directory where the file starts.
        archive_directory: The directory where the file will be moved.

    Returns:
        The path of the file in the archive directory.

    Raises:
        FileNotFoundError: The file is in neither directory.
        OSError: The file could not be moved.
    """
    initial_file_path = initial_directory / file_name
    archived_file_path = archive_directory / file_name
    logger.debug(
        f"Archiving file `{initial_file_path}` to `{archived_file_path}`"
    )
    sftp_client = sftp_resource.get_client()
    try:
        return _archive(
            logger,
            sftp_client,
            initial_file_path,
            archived_file_path,
            archive_directory,
        )
    finally:
        close_client(logger, sftp_client)


def list_attr(
    logger: logging.Logger,
    sftp_resource: Resource,
    directory: pathlib.Path,
    name_pattern: Optional[str] = None,
    minimum_age_seconds: Optional[float] = None,
) -> list[paramiko.SFTPAttributes]:
    """The attributes of the files in a directory on an SFTP server.

    Subdirectories (e.g. an `Archive/` folder created alongside the watched
    files) are excluded by checking `st_mode` for "is a directory" rather
    than "is a regular file": OpenSSH's sftp-server returns `lstat`
    attributes for `READDIR`, so a file reached through a symlink has
    `S_IFLNK`, not `S_IFREG`, and an "only regular files" filter would drop
    it - permanently masking any delivery through a symlinked watched
    directory, the very failure this filter exists to prevent. A
    subdirectory's own `st_mtime` would otherwise enter a sensor's
    `max(st_mtime)` cursor calculation and could push the cursor above a
    genuinely new file's mtime, permanently masking that file since the
    watermark never moves back.

    For the same reason, an entry whose `st_mode` is `None` - paramiko
    leaves it unset when the server's `READDIR` response omits
    `SSH_FILEXFER_ATTR_PERMISSIONS` - is treated as "not a directory" and
    kept, rather than dropped: excluding an unknown mode would itself be the
    permanent-masking failure this filter exists to prevent.

    An entry whose `st_mtime` is unset is likewise kept, but note what that
    buys and what it does not. A loader that reads whatever this returns
    (`barrett_cyclecount_local`) does load it. A sensor cannot fire for it:
    `definitions._get_updated_timestamp` builds `max(st_mtime)` and has no
    timestamp to compare, so such an entry reaches Snowflake only on the
    domain's daily backstop schedule. Keeping it is therefore what makes
    that backstop sufficient, not what makes the sensor work.

    An entry whose name starts with `EXCEL_LOCK_FILE_PREFIX` (`~$`) is
    always excluded, regardless of `name_pattern`: it is an Excel/Office
    temporary lock file, not a delivery, and `fnmatch` alone cannot tell it
    apart from a real file matching the same glob (see
    `EXCEL_LOCK_FILE_PREFIX`'s own comment).

    Args:
        logger: Logger used for informational logging.
        sftp_resource: Resource used to obtain an SFTP client.
        directory: The directory on the SFTP server to list.
        name_pattern: Optional glob (per `fnmatch`) an entry's name must
            match to be included. Use this so a sensor's cursor calculation
            only considers the same files the downstream loader's glob
            will actually pick up.
        minimum_age_seconds: Optional minimum age, in seconds, an entry's
            `st_mtime` must have (relative to now) to be included. Use this
            so neither a sensor nor a loader reads a file the 3PL is still
            uploading; the next tick picks it up once it has settled.
            Defaults to `None`, which keeps every entry regardless of age.
            An entry whose `st_mtime` is unset is always kept, for the same
            "treat unknown as safe to keep" reason an unset `st_mode` is
            kept above.
    """
    logger.info(f'Checking directory "{directory}"')
    sftp_client = sftp_resource.get_client()
    now = time.time()
    try:
        sftp_client.chdir(str(directory))
        entries = [
            attr
            for attr in sftp_client.listdir_attr()
            if (attr.st_mode is None or not stat.S_ISDIR(attr.st_mode))
            and not attr.filename.startswith(EXCEL_LOCK_FILE_PREFIX)
            and (
                name_pattern is None
                or fnmatch.fnmatch(attr.filename, name_pattern)
            )
        ]
    finally:
        close_client(logger, sftp_client)
    if minimum_age_seconds is None:
        return entries
    return _settled(logger, entries, now, minimum_age_seconds)


def _settled(
    logger: logging.Logger,
    entries: list[paramiko.SFTPAttributes],
    now: float,
    minimum_age_seconds: float,
) -> list[paramiko.SFTPAttributes]:
    """The entries at least `minimum_age_seconds` old, logging the rest.

    The exclusions are logged with their computed age because the two
    clocks involved are not the same one: `now` is this process's, while
    `st_mtime` is the SFTP server's. Skew between them shifts every age,
    and a server running more than `minimum_age_seconds` ahead would hold
    a delivery back indefinitely while the older files keep loading
    normally - a silent outcome unless the ages are visible.
    """
    settled = []
    excluded = []
    for attr in entries:
        if attr.st_mtime is None or now - attr.st_mtime >= minimum_age_seconds:
            settled.append(attr)
        else:
            excluded.append(f"{attr.filename} ({now - attr.st_mtime:.0f}s)")
    if excluded:
        logger.info(
            f"Excluding {len(excluded)} entries younger than "
            f"{minimum_age_seconds}s, aged by this process's clock against "
            f"the server's mtime: {excluded}"
        )
    return settled


def list_attr_tolerating_missing_directory(
    logger: logging.Logger,
    sftp_resource: Resource,
    directory: pathlib.Path,
    name_pattern: Optional[str] = None,
    minimum_age_seconds: Optional[float] = None,
) -> list[paramiko.SFTPAttributes]:
    """`list_attr`'s result, with a missing directory treated as empty.

    A watched directory is not guaranteed to exist at any given moment: it
    can be renamed or moved by the 3PL, it may not have been created yet in
    a fresh environment, and one sensor watching several directories must
    not fail wholesale because a single optional subdirectory is absent -
    `paramiko`'s `chdir` raises `FileNotFoundError` for a missing path (see
    `_exists`'s docstring for why that mapping is trustworthy). Without this
    tolerance, that surfaces as an infrastructure error on every sensor tick
    instead of a normal "folder missing, skip" outcome.

    See `list_attr` for `name_pattern` and `minimum_age_seconds`; both are
    forwarded unchanged and default to `None`.
    """
    try:
        return list_attr(
            logger,
            sftp_resource,
            directory,
            name_pattern=name_pattern,
            minimum_age_seconds=minimum_age_seconds,
        )
    except FileNotFoundError:
        logger.info(f'Directory "{directory}" not found; treating as empty')
        return []


def close_client(
    logger: logging.Logger, sftp_client: paramiko.SFTPClient
) -> None:
    """A best-effort close of an SFTP client's channel and its transport.

    `Resource.get_client` builds a fresh `paramiko.Transport` per call and
    never closes it. A live `Transport` is referenced by its own I/O thread,
    so it is not garbage-collectable - each call otherwise leaks a thread
    and a socket for the life of the sensor daemon. Best-effort: a failure
    here must never mask whatever the client was actually used for (e.g. a
    `FileNotFoundError` from `chdir`, propagating through the caller's
    `finally`). The catch is deliberately narrow rather than bare: a channel
    or transport close raises paramiko's own `SSHException`, or the
    `OSError`/`EOFError` a dead socket gives.
    """
    try:
        channel = sftp_client.get_channel()
        sftp_client.close()
        transport = channel.get_transport() if channel is not None else None
        if transport is not None:
            transport.close()
    except (OSError, EOFError, paramiko.SSHException) as exc:
        logger.debug(f"Failed to close SFTP client cleanly: {exc}")


def _archive(
    logger: logging.Logger,
    sftp_client: paramiko.SFTPClient,
    initial_file_path: pathlib.Path,
    archived_file_path: pathlib.Path,
    archive_directory: pathlib.Path,
) -> pathlib.Path:
    """The archived path of a file moved, overwriting, on an open client.

    Split out of `archive` purely so that function can close the client it
    opened in a `finally`, whichever of the several paths below it leaves by.
    """
    if not _exists(sftp_client, initial_file_path):
        if not _exists(sftp_client, archived_file_path):
            raise FileNotFoundError(
                f"Cannot archive `{initial_file_path}`, for it is in neither "
                f"that location nor `{archive_directory}`"
            )
        logger.info(
            f"`{initial_file_path}` is archived at `{archived_file_path}` "
            "already, so nothing is moved"
        )
        return archived_file_path
    try:
        # Atomic overwrite where supported (not on the UNIS server).
        sftp_client.posix_rename(
            str(initial_file_path),
            str(archived_file_path),
        )
    except OSError as posix_err:
        # Server lacks posix-rename (or it failed otherwise). Plain rename will
        # not overwrite, so clear any existing destination first, then rename.
        logger.warning(
            f"posix_rename failed ({posix_err}); removing any existing "
            "destination and falling back to standard rename"
        )
        try:
            sftp_client.remove(str(archived_file_path))
        except OSError as remove_err:
            # Destination did not exist - nothing to clear.
            logger.debug(
                f"No existing destination to remove at "
                f"`{archived_file_path}` ({remove_err})"
            )
        try:
            sftp_client.rename(
                str(initial_file_path),
                str(archived_file_path),
            )
        except OSError as rename_err:
            raise OSError(
                f"Failed to archive `{initial_file_path}` to "
                f"`{archived_file_path}`: posix_rename failed "
                f"({posix_err}); rename fallback also failed ({rename_err})"
            ) from rename_err
    return archived_file_path


def _exists(sftp_client: paramiko.SFTPClient, path: pathlib.Path) -> bool:
    """Whether a path is present on the SFTP server.

    Only a missing path answers ``False``. paramiko tags its errors with an
    errno, which Python resolves to ``FileNotFoundError`` for a missing path
    and to ``PermissionError`` or a plain ``OSError`` otherwise. Those latter
    two propagate: reading a permission or transport failure as absence would
    let a caller report a file as archived already, or blame a missing file
    for what is really a broken connection.
    """
    try:
        sftp_client.stat(str(path))
    except FileNotFoundError:
        return False
    return True
