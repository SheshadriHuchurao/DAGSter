"""In this module is how a Universal delivery is found on the SFTP site.

Nothing here moves a file: `universal_assets` already archives each one.
"""

import collections
import dataclasses
import datetime
import hashlib
import logging
import pathlib
from typing import Final, Union

import paramiko

import dagster
from sharkninja.common import sftp
from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)

Logger = Union[logging.Logger, dagster.DagsterLogManager]

# The likeliest reason each report's file is missing.
_NOT_FOUND_HINTS: Final = {
    universal_constants.INVENTORY_CONFIG.identifier: (
        "Inventory lands daily at about 10:00 UTC. Re-run once it has."
    ),
    universal_constants.CYCLECOUNT_CONFIG.identifier: (
        "Cycle count is not delivered at weekends."
    ),
}


@dataclasses.dataclass(frozen=True)
class Delivery:
    """One delivered file.

    Attributes:
        name: The name the 3PL delivered.
        size: Its size in bytes.
        mtime: When it was written; archiving is a rename and keeps it, so
          only a resend changes it.
        remote_path: Where it is on the SFTP site.
    """

    name: str
    size: int
    mtime: int
    remote_path: pathlib.Path


def searched_directories(
    config: universal_constants.UniversalReportConfig,
) -> tuple[pathlib.Path, ...]:
    """The inbox, then the archive `universal_assets` moves files to."""
    return (
        pathlib.Path(config.remote_directory),
        pathlib.Path(config.archive_directory),
    )


def _list(
    logger: Logger,
    config: universal_constants.UniversalReportConfig,
    multiple_sftp_resource: sftp.Resource,
    directory: pathlib.Path,
) -> list[paramiko.SFTPAttributes]:
    """The settled files of this report in a directory."""
    return sftp.list_attr_tolerating_missing_directory(
        logger,
        multiple_sftp_resource,
        directory,
        name_pattern=config.glob,
        minimum_age_seconds=universal_constants.MINIMUM_AGE,
    )


def deliveries_by_date(
    logger: Logger,
    config: universal_constants.UniversalReportConfig,
    multiple_sftp_resource: sftp.Resource,
    earliest: datetime.date,
) -> dict[datetime.date, list[Delivery]]:
    """Every settled file from `earliest`, by the date its name carries.

    A cycle count date can have several files, e.g. a second count later in
    the day, and all of them are loaded, as the deprecated pipeline does.
    Inventory keeps only its latest, since its load replaces the whole date.
    A name in both directories is read from the inbox.
    """
    found: dict[str, Delivery] = {}
    for directory in searched_directories(config):
        for attributes in _list(
            logger, config, multiple_sftp_resource, directory
        ):
            found.setdefault(
                attributes.filename,
                Delivery(
                    attributes.filename,
                    attributes.st_size or 0,
                    int(attributes.st_mtime or 0),
                    directory / attributes.filename,
                ),
            )
    by_date: dict[datetime.date, list[Delivery]] = collections.defaultdict(
        list
    )
    for delivery in sorted(found.values(), key=lambda d: d.name):
        date = config.delivery_date(delivery.name)
        if date and date >= earliest:
            by_date[date].append(delivery)
    if config.identifier in universal_constants.LATEST_DELIVERY_ONLY:
        for date, dated in by_date.items():
            if len(dated) > 1:
                logger.warning(
                    f"{config.identifier} {date}: {[d.name for d in dated]} "
                    "share a date; loading only the latest."
                )
                by_date[date] = [max(dated, key=lambda d: (d.mtime, d.name))]
    return dict(by_date)


def files_digest(deliveries: list[Delivery]) -> str:
    """A short fingerprint of a date's files, which changes when one is
    added or resent."""
    listing = "\n".join(
        f"{delivery.name}:{delivery.size}:{delivery.mtime}"
        for delivery in sorted(deliveries, key=lambda d: d.name)
    )
    return hashlib.sha256(listing.encode()).hexdigest()[:12]


def find_delivered_files(
    context: dagster.AssetExecutionContext,
    config: universal_constants.UniversalReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> list[Delivery]:
    """Every file of this partition's date.

    Raises:
        ValueError: When neither directory holds one.
    """
    date = datetime.date.fromisoformat(context.partition_key)
    found = deliveries_by_date(
        context.log, config, multiple_sftp_resource, date
    ).get(date, [])
    if not found:
        raise ValueError(
            f"No file matching `{config.glob}` for {context.partition_key} "
            f"in {[str(d) for d in searched_directories(config)]}. "
            f"{_NOT_FOUND_HINTS[config.identifier]}"
        )
    context.log.info(
        f"{config.identifier} files for {context.partition_key}: "
        f"{[str(delivery.remote_path) for delivery in found]}"
    )
    return found
