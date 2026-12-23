"""In this module is how the Metro deliveries are found on the SFTP site.

Nothing here moves a file: the SFTP account is shared with other 3PLs.
"""

import contextlib
import dataclasses
import datetime
import logging
import pathlib
import re
from collections.abc import Iterator
from typing import Any, Union, cast

import paramiko

import dagster
from sharkninja.common import sftp
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)

Logger = Union[logging.Logger, dagster.DagsterLogManager]


@dataclasses.dataclass(frozen=True)
class Delivery:
    """One delivered file.

    Attributes:
        file_name: As delivered, without any archive suffix.
        remote_path: Where it is now, in the inbox or the archive.
        size: Its size in bytes, which archiving keeps.
        mtime: Its modification time, which archiving keeps.
    """

    file_name: str
    remote_path: pathlib.Path
    size: Union[int, None] = None
    mtime: Union[int, None] = None

    @property
    def key(self) -> str:
        """The name the file is known by, whatever its case."""
        return self.file_name.casefold()


@dataclasses.dataclass(frozen=True)
class Listing:
    """What one look at the SFTP site found for a report.

    Attributes:
        by_date: Every settled delivery, by date, each file once.
        present: The keys of every file seen, settled or still being
          written, so a file mid-upload is not taken for a withdrawn one.
    """

    by_date: dict[datetime.date, list[Delivery]]
    present: frozenset[str]


@contextlib.contextmanager
def one_connection(
    logger: Logger, multiple_sftp_resource: sftp.Resource
) -> Iterator[sftp.Resource]:
    """A resource whose every client is one connection, closed on exit.

    `sftp.list_attr` and `utils.download_files_from_sftp` each open and
    close a connection of their own; this lets them share one.
    """
    sftp_client = multiple_sftp_resource.get_client()
    try:
        yield cast(sftp.Resource, _SharedConnection(sftp_client))
    finally:
        sftp.close_client(logger, sftp_client)


def list_deliveries(
    logger: Logger,
    config: metro_constants.MetroReportConfig,
    session: sftp.Resource,
) -> Listing:
    """The report's deliveries in its archive and inbox.

    Each directory is listed twice over the one connection: once for every
    file present, once for the settled ones, which `sftp.list_attr` logs
    the held-back entries of.
    """
    settled = {}
    present: set[str] = set()
    for directory in _directories(config):
        present |= {
            delivered_name(entry.filename).casefold()
            for entry in _csv_files(logger, session, directory, None)
        }
        settled[directory] = _csv_files(
            logger, session, directory, metro_constants.MINIMUM_AGE
        )
    return Listing(by_date(logger, config, settled), frozenset(present))


def by_date(
    logger: Logger,
    config: metro_constants.MetroReportConfig,
    listings: dict[pathlib.Path, list[paramiko.SFTPAttributes]],
) -> dict[datetime.date, list[Delivery]]:
    """The listed files by date; `listings` is ordered archive first.

    The inbox wins, and a file archived more than once is taken from its
    latest collection, whatever the case of either name.
    """
    chosen: dict[str, Delivery] = {}
    for directory, entries in listings.items():
        # Sorted ignoring case, as the key is, so the later collection's
        # suffix decides which copy wins.
        for entry in sorted(
            entries, key=lambda entry: entry.filename.casefold()
        ):
            delivery = Delivery(
                delivered_name(entry.filename),
                directory / entry.filename,
                entry.st_size,
                entry.st_mtime,
            )
            chosen[delivery.key] = delivery
    dated: dict[datetime.date, list[Delivery]] = {}
    ignored = []
    for delivery in sorted(chosen.values(), key=lambda found: found.key):
        date = delivery_date(config, delivery.file_name)
        if date is not None:
            dated.setdefault(date, []).append(delivery)
        elif _is_unexpected(config, delivery):
            ignored.append(delivery.file_name)
    if ignored:
        logger.warning(
            f"{config.identifier}: {len(ignored)} files are not loaded, as "
            f"they are rejected, misfiled, unrecognized or have no usable "
            f"date: {ignored}"
        )
    return dated


def delivered_name(file_name: str) -> str:
    """A file's name as delivered, with any archive suffix removed."""
    return re.sub(
        metro_constants.ARCHIVE_SUFFIX_PATTERN,
        "",
        file_name,
        flags=re.IGNORECASE,
    )


def is_the_reports(
    config: metro_constants.MetroReportConfig, name: str
) -> bool:
    """Whether a delivered name is this report's, whatever its date."""
    return bool(re.match(config.name_pattern, name, re.IGNORECASE))


def delivery_date(
    config: metro_constants.MetroReportConfig, file_name: str
) -> Union[datetime.date, None]:
    """The date a delivered name carries, or `None` if it is not the
    report's, was rejected, or has a malformed date."""
    if file_name.lower().startswith(metro_constants.REJECTED_PREFIX):
        return None
    if not is_the_reports(config, file_name):
        return None
    match = re.search(config.date_pattern, file_name)
    if not match:
        return None
    try:
        return datetime.date(
            int(match["year"]), int(match["month"]), int(match["day"])
        )
    except ValueError:
        return None


def _directories(
    config: metro_constants.MetroReportConfig,
) -> tuple[pathlib.Path, pathlib.Path]:
    """The archive, then the inbox, which therefore wins."""
    return (
        pathlib.Path(config.archive_directory),
        pathlib.Path(config.remote_directory),
    )


def _csv_files(
    logger: Logger,
    session: sftp.Resource,
    directory: pathlib.Path,
    minimum_age: Union[float, None],
) -> list[paramiko.SFTPAttributes]:
    """A directory's CSV files, whatever the extension's case."""
    return [
        entry
        for entry in sftp.list_attr_tolerating_missing_directory(
            logger, session, directory, minimum_age_seconds=minimum_age
        )
        if entry.filename.lower().endswith(metro_constants.EXTENSION)
    ]


def _is_unexpected(
    config: metro_constants.MetroReportConfig, delivery: Delivery
) -> bool:
    """Whether a file no report loads deserves a warning.

    A file in the report's own archive, or one that is the report's but
    cannot be dated, is odd; so is an inbox file no report sharing the
    inbox recognizes. The sibling report's files are not.
    """
    if is_the_reports(config, delivery.file_name):
        return True
    if delivery.remote_path.parent == pathlib.Path(config.archive_directory):
        return True
    return not any(
        is_the_reports(other, delivery.file_name)
        for other in metro_constants.CONFIGS
        if other.remote_directory == config.remote_directory
    )


class _SharedConnection:
    """Stands in for `sftp.Resource`, handing out one open client."""

    def __init__(self, sftp_client: paramiko.SFTPClient) -> None:
        self._sftp_client = sftp_client

    def get_client(self) -> paramiko.SFTPClient:
        """The shared client, which its users cannot close."""
        return cast(paramiko.SFTPClient, _KeptOpen(self._sftp_client))


class _KeptOpen:
    """An SFTP client whose `close` is left to `one_connection`."""

    def __init__(self, sftp_client: paramiko.SFTPClient) -> None:
        self._sftp_client = sftp_client

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sftp_client, name)

    def close(self) -> None:
        """Nothing: the connection outlives each use of it."""

    def get_channel(self) -> None:
        """No channel, so `sftp.close_client` leaves the transport open."""
