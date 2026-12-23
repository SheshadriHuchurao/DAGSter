"""In this module is how a Motivational delivery is found on the SFTP site.

Nothing here moves a file: the deprecated pipeline and
`motivational_inventory` already archive from the same directories.
"""

import dataclasses
import datetime
import logging
import pathlib
import re
from typing import Final, Union

import dagster
from sharkninja.common import sftp
from sharkninja.third_party_logistics.assets import _sftp_family
from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)
from sharkninja.third_party_logistics.families.motivational import (
    partitions,
)

Logger = Union[logging.Logger, dagster.DagsterLogManager]

_LEADING_DIGITS: Final = re.compile(r"^\d+")

_ARCHIVE_SUFFIX: Final = re.compile(motivational_constants.ARCHIVE_SUFFIX)


@dataclasses.dataclass(frozen=True)
class DeliveryKey:
    """One merchant's delivery for one date."""

    merchant_id: str
    date: datetime.date


def delivery_date(
    file_name: str, date_pattern: str
) -> Union[datetime.date, None]:
    """The date a file's name carries, or `None` for a malformed name."""
    match = re.match(date_pattern, file_name)
    if not match:
        return None
    try:
        return datetime.date(*(int(group) for group in match.groups()))
    except ValueError:
        return None


def delivered_name(file_name: str) -> str:
    """A file's name as delivered, whether it was read from the inbox or
    the archive."""
    return _ARCHIVE_SUFFIX.sub("", file_name)


def searched_directories(
    config: motivational_constants.MotivationalReportConfig,
    merchant_id: str,
) -> tuple[pathlib.Path, ...]:
    """The inbox, then the merchant's archive when it has one."""
    inbox = pathlib.Path(config.remote_directory)
    archive = config.merchants.archives.get(merchant_id)
    return (inbox,) if archive is None else (inbox, pathlib.Path(archive))


def _list(
    logger: Logger,
    multiple_sftp_resource: sftp.Resource,
    directory: pathlib.Path,
    name_pattern: str,
) -> list:
    """The settled files in a directory matching a glob."""
    return sftp.list_attr_tolerating_missing_directory(
        logger,
        multiple_sftp_resource,
        directory,
        name_pattern=name_pattern,
        minimum_age_seconds=motivational_constants.MINIMUM_AGE,
    )


def delivered_dates(
    logger: Logger,
    config: motivational_constants.MotivationalReportConfig,
    multiple_sftp_resource: sftp.Resource,
    merchant_id: str,
) -> set[datetime.date]:
    """Every date one merchant has a settled delivery for."""
    return {
        date
        for directory in searched_directories(config, merchant_id)
        for attributes in _list(
            logger,
            multiple_sftp_resource,
            directory,
            config.glob(merchant_id),
        )
        if (date := delivery_date(attributes.filename, config.date_pattern))
    }


def matching_file_names(
    logger: Logger,
    config: motivational_constants.MotivationalReportConfig,
    multiple_sftp_resource: sftp.Resource,
    delivery: DeliveryKey,
    directory: pathlib.Path,
) -> list[str]:
    """One delivery's file names in a directory, newest last by mtime."""
    matching = [
        attributes
        for attributes in _list(
            logger,
            multiple_sftp_resource,
            directory,
            config.glob(delivery.merchant_id),
        )
        if delivery_date(attributes.filename, config.date_pattern)
        == delivery.date
    ]
    matching.sort(
        key=lambda attributes: (attributes.st_mtime or 0, attributes.filename)
    )
    return [attributes.filename for attributes in matching]


def delivery_exists(
    logger: Logger,
    config: motivational_constants.MotivationalReportConfig,
    multiple_sftp_resource: sftp.Resource,
    delivery: DeliveryKey,
) -> bool:
    """Whether any searched directory holds this delivery."""
    return any(
        matching_file_names(
            logger, config, multiple_sftp_resource, delivery, directory
        )
        for directory in searched_directories(config, delivery.merchant_id)
    )


def find_delivered_file(
    context: dagster.AssetExecutionContext,
    config: motivational_constants.MotivationalReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> pathlib.Path:
    """The remote path of this partition's delivery.

    Raises:
        ValueError: When no searched directory holds it.
    """
    merchant_id = partitions.partition_merchant_id(context)
    delivery = DeliveryKey(merchant_id, partitions.partition_date(context))
    return _sftp_family.select_delivered_file(
        context,
        searched_directories(config, merchant_id),
        lambda directory: matching_file_names(
            context.log, config, multiple_sftp_resource, delivery, directory
        ),
        pattern=config.glob(merchant_id),
        not_found_hint=(
            "A delivery lands the day after its date. Re-run once it has."
        ),
    )


def undeclared_merchant_ids(
    logger: Logger,
    config: motivational_constants.MotivationalReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> list[str]:
    """Merchants delivering this report that the config does not name.

    Logged as a warning, since their files would otherwise be skipped
    silently.
    """
    seen = {
        merchant_id.group()
        for attributes in _list(
            logger,
            multiple_sftp_resource,
            pathlib.Path(config.remote_directory),
            f"*{motivational_constants.EXTENSION}",
        )
        if delivery_date(attributes.filename, config.date_pattern)
        and (merchant_id := _LEADING_DIGITS.match(attributes.filename))
    }
    known = set(config.merchants.accepted) | set(config.merchants.excluded)
    undeclared = sorted(seen - known)
    if undeclared:
        logger.warning(
            f"{config.identifier}: merchants {undeclared} deliver to "
            f"{config.remote_directory} but are not in the config, so "
            "nothing of theirs is loaded."
        )
    return undeclared
