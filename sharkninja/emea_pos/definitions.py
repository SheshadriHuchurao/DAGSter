"""In this module is an object containing EMEA POS Dagster definitions."""

import datetime
import logging

import paramiko

import dagster
from sharkninja.common import constants, env_id, sftp, utils
from sharkninja.emea_pos import _assets, _common, _constants

_asset_loader = utils.AssetLoader(_constants.EMEA_POS)
loaded_assets = _asset_loader.load(_assets)
_job = utils.define_asset_job(_constants.EMEA_POS, "sftp_to_s3", loaded_assets)


@dagster.sensor(
    job=_job,
    minimum_interval_seconds=constants.FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def emea_pos_sensor(
    context: dagster.SensorEvaluationContext,
    emea_pos_sftp_resource: sftp.Resource,
) -> dagster.SensorResult:
    """Checks the SFTP server for new EMEA POS files."""
    sftp_client = emea_pos_sftp_resource.get_client()
    attributes = sftp_client.listdir_attr(str(_constants.SFTP_DIRECTORY))
    # An unreadable archive fails the tick, which requests nothing and leaves
    # every file to be picked up once it is readable again. Carrying on with
    # an empty archive would be worse in both directions: a run key is spent
    # whatever the run's outcome, so files requested while the directory is
    # missing would upload to S3, fail to archive, and never be requested
    # again; and a transient failure would empty the set of claimed Saturdays
    # and admit a Currys duplicate.
    archived_attributes = sftp_client.listdir_attr(
        str(_constants.ARCHIVE_SFTP_DIRECTORY)
    )
    file_names = _filter_file_names(
        context.log, attributes, archived_attributes
    )
    context.log.info(f"Found {len(file_names)} EMEA POS files")
    return dagster.SensorResult(
        run_requests=[
            dagster.RunRequest(run_key=name, partition_key=name)
            for name in file_names
        ],
        dynamic_partitions_requests=[
            _common.partitions_def.build_add_request(file_names)
        ],
    )


defs = dagster.Definitions(
    assets=loaded_assets,
    jobs=[_job],
    resources={
        "emea_pos_sftp_resource": sftp.Resource(
            host=dagster.EnvVar("EMEA_POS_SFTP_SERVER"),
            username=dagster.EnvVar("EMEA_POS_SFTP_USER"),
            password=dagster.EnvVar("EMEA_POS_SFTP_PASSWORD"),
        )
    },
    sensors=[
        emea_pos_sensor,
    ],
)


def _filter_file_names(
    logger: logging.Logger,
    file_attributes: list[paramiko.SFTPAttributes],
    archived_attributes: list[paramiko.SFTPAttributes],
) -> list[str]:
    """Filters the given list of file names."""
    edi_files = [
        attr
        for attr in file_attributes
        if attr.filename.endswith(_constants.EDI_SUFFIX)
    ]
    from_desired_companies = _filter_by_company(edi_files)
    return _filter_out_second_currys_saturday(
        logger, from_desired_companies, archived_attributes
    )


def _filter_by_company(
    file_attributes: list[paramiko.SFTPAttributes],
) -> list[paramiko.SFTPAttributes]:
    """Filters the given list of file names to only include those from desired companies."""
    from_desired_companies: list[paramiko.SFTPAttributes] = []
    for attr in file_attributes:
        for prefix in _constants.PREFIX_TO_FOLDER:
            if attr.filename.startswith(prefix):
                from_desired_companies.append(attr)
                break
    return from_desired_companies


def _filter_out_second_currys_saturday(
    logger: logging.Logger,
    file_attributes: list[paramiko.SFTPAttributes],
    archived_attributes: list[paramiko.SFTPAttributes],
) -> list[str]:
    """Filters out the second Currys Saturday file.

    The archived files seed the set of claimed Saturdays. Without them the
    rule would read only the drop directory, and once the retained file had
    been archived the file this rule had deliberately skipped would become the
    earliest one left for its Saturday and be ingested on the next tick.
    """
    claimed_saturdays = _claimed_currys_saturdays(archived_attributes)
    retained: list[str] = []
    sorted_by_time = sorted(
        file_attributes, key=lambda attr: attr.st_mtime or 0
    )
    for attr in sorted_by_time:
        if attr.filename.startswith(_constants.CURRYS_PREFIX):
            if not attr.st_mtime:
                # The rule cannot be applied without a modification time.
                # Keeping the file is the safer failure: a duplicate can be
                # dropped downstream, a discarded delivery cannot be recovered.
                logger.warning(
                    f"Keeping `{attr.filename}`, for it has no modification "
                    "time to check the Currys duplicate-Saturday rule against"
                )
            else:
                saturday = _saturday(attr.st_mtime)
                if saturday:
                    if saturday in claimed_saturdays:
                        logger.info(
                            f"Skipping `{attr.filename}`, for it is the "
                            f"second {saturday.isoformat()} Currys file"
                        )
                        continue  # Skip this file
                    claimed_saturdays.add(saturday)
        retained.append(attr.filename)
    return retained


def _claimed_currys_saturdays(
    file_attributes: list[paramiko.SFTPAttributes],
) -> set[datetime.date]:
    """The Saturdays whose Currys file has already been taken.

    An SFTP rename preserves the modification time, so an archived file still
    carries the timestamp the duplicate-Saturday rule was applied to.
    """
    claimed: set[datetime.date] = set()
    for attr in file_attributes:
        # The drop directory is filtered to `.edi` before this rule sees it,
        # so the archive is too. Anything else the archive holds that carries
        # the prefix would otherwise claim a Saturday and skip a real
        # delivery.
        if not attr.filename.endswith(_constants.EDI_SUFFIX):
            continue
        if not attr.filename.startswith(_constants.CURRYS_PREFIX):
            continue
        if not attr.st_mtime:
            continue
        saturday = _saturday(attr.st_mtime)
        if saturday:
            claimed.add(saturday)
    return claimed


def _saturday(modification_time: int) -> datetime.date | None:
    """The date of a modification time falling on a Saturday, else `None`."""
    as_datetime = datetime.datetime.fromtimestamp(
        modification_time, tz=_constants.TIME_ZONE
    )
    if as_datetime.weekday() != _constants.SATURDAY:
        return None
    return as_datetime.date()
