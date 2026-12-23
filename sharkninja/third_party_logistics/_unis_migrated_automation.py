"""In this module is the automation for the two UNIS `_migrated` reports.

Kept out of `definitions.py`, which this family would otherwise take past
pylint's thousand-line limit. The two jobs live here as well, because the
sensors and schedules reference them and keeping them together avoids
importing back into `definitions.py`.
"""

import datetime
from typing import Final, Union

import dagster
from sharkninja.common import constants, env_id, sftp, utils
from sharkninja.third_party_logistics import _constants, _sftp_automation
from sharkninja.third_party_logistics.assets import (
    _unis_family,
    unis_assets_migrated,
)

_UNIS_CYCLECOUNT_CONFIG: Final = _constants.unis_config(
    "unis_cyclecount_migrated"
)
_UNIS_INVENTORY_CONFIG: Final = _constants.unis_config(
    "unis_inventory_migrated"
)


def _unis_migrated_job(
    identifier: str,
) -> (
    dagster._core.definitions.unresolved_asset_job_definition.UnresolvedAssetJobDefinition
):
    """One UNIS report's job, selecting only that report's assets.

    A job per report rather than one for both, so a day cycle count does
    not deliver cannot fail inventory, which delivers every day.

    `dagster.in_process_executor` keeps a run to one process, and so to one
    SFTP session. It does not serialize runs against each other, so a wide
    backfill wants either serial partition submission or a limit configured
    on `UNIS_SFTP_POOL`.

    Args:
        identifier: The report's table name, which names the job.

    Returns:
        The job, named `third_party_logistics_<identifier>`.
    """
    return utils.define_asset_job(
        _constants.THIRD_PARTY_LOGISTICS,
        identifier,
        dagster.AssetSelection.assets(
            *[
                asset_key
                for asset in unis_assets_migrated.UNIS_MIGRATED_ASSETS
                for asset_key in asset.keys
                if asset_key.to_user_string().startswith(identifier)
            ]
        ),
        executor_def=dagster.in_process_executor,
    )


unis_cyclecount_migrated_job = _unis_migrated_job("unis_cyclecount_migrated")


unis_inventory_migrated_job = _unis_migrated_job("unis_inventory_migrated")


def _skip_reason_if_either_unis_report_runs(
    context: Union[
        dagster.ScheduleEvaluationContext, dagster.SensorEvaluationContext
    ],
) -> Union[dagster.SkipReason, None]:
    """A skip while *either* UNIS `_migrated` job has a non-terminal run.

    Both reports' jobs read the one UNIS account, which refuses a second
    session, and a report's own overlap guard cannot see the other's runs.
    This covers every automated launch; an ad-hoc materialization or a
    backfill is still only held back by a limit on `UNIS_SFTP_POOL`.

    Args:
        context: The evaluating sensor's or schedule's context.

    Returns:
        The first report's skip reason, or `None` when neither is running.
    """
    for config in _constants.UNIS_MIGRATED_CONFIGS:
        skip_reason = utils.skip_reason_if_job_running(
            context,
            f"{_constants.THIRD_PARTY_LOGISTICS}_{config.identifier}",
        )
        if skip_reason:
            return skip_reason
    return None


def _unis_migrated_partition_keys(
    context: dagster.SensorEvaluationContext,
    unis_sftp_resource: sftp.Resource,
    config: _constants.UNISReportConfig,
) -> list[str]:
    """The dates one UNIS report has a settled delivery for.

    The archive is read as well as the inbox, unlike the GXO family's
    sensor, because the deprecated pipelines move a delivery out of the
    inbox within minutes of it landing - so an inbox-only listing never sees
    the current day. Bounding the result to `UNIS_SENSOR_LOOKBACK_DAYS` is
    what makes that safe: the archive reaches back to 2021, and an unbounded
    tick would request a partition for every file in it.

    Args:
        context: The evaluating sensor's context, for its logger.
        unis_sftp_resource: The UNIS SFTP account.
        config: The report's config.

    Returns:
        The dates, oldest first, each a valid partition key.
    """
    report_partitions_def = _unis_family.partitions_def(config)
    earliest = max(
        config.file_dates.first_partition,
        (
            datetime.datetime.now(tz=datetime.timezone.utc).date()
            - datetime.timedelta(days=_constants.UNIS_SENSOR_LOOKBACK_DAYS)
        ).isoformat(),
    )
    dates: set[str] = set()
    for directory in _unis_family.searched_directories(config):
        file_attributes = sftp.list_attr_tolerating_missing_directory(
            context.log,
            unis_sftp_resource,
            directory,
            # The same glob the report's assets download with, so the sensor
            # and the load can never disagree on what belongs to a report.
            name_pattern=config.pattern,
            minimum_age_seconds=_constants.UNIS_MINIMUM_AGE,
        )
        dates |= {
            date
            for attributes in file_attributes
            if (
                date := _unis_family.delivery_date(
                    attributes.filename, config.file_dates.pattern
                )
            )
            and date >= earliest
            # `delivery_date` reads the digits a name carries without
            # checking they are a date, so `..._20260931` and a mistyped
            # year both reach here. Dagster rejects a run request for a
            # partition that does not exist, and rejects the whole result
            # with it, so one such name in the directory would stop every
            # valid delivery from loading on every tick.
            and report_partitions_def.has_partition_key(date)
        }
    return sorted(dates)


def _unis_migrated_sensor_result(
    context: dagster.SensorEvaluationContext,
    unis_sftp_resource: sftp.Resource,
    config: _constants.UNISReportConfig,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """One UNIS report's sensor result.

    The run key is the delivery's date rather than the file's mtime, which
    advances while a 3PL is still writing and so mints a fresh key for one
    delivery on every tick. A date cannot move, so Dagster itself guarantees
    one run a day a report.

    The two reports are requested independently rather than waiting for
    both to arrive, as the GXO family does, because they are not delivered
    as a batch: inventory arrives every day, cycle count most weekdays.

    Args:
        context: The evaluating sensor's context.
        unis_sftp_resource: The UNIS SFTP account.
        config: The report's config.

    Returns:
        A run request for the oldest delivery not yet requested, or a skip.
    """
    skip_reason = _skip_reason_if_either_unis_report_runs(context)
    if skip_reason:
        return skip_reason
    return _sftp_automation.oldest_unrequested(
        context,
        config.identifier,
        _sftp_automation.sensor_result(
            context,
            config.identifier,
            _unis_migrated_partition_keys(context, unis_sftp_resource, config),
        ),
    )


@dagster.sensor(
    job=unis_cyclecount_migrated_job,
    minimum_interval_seconds=constants.FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def unis_cyclecount_migrated(
    context: dagster.SensorEvaluationContext,
    unis_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for UNIS cycle count deliveries.

    The report arrives most weekdays rather than every day, so a tick that
    finds nothing is ordinary.
    """
    return _unis_migrated_sensor_result(
        context, unis_sftp_resource, _UNIS_CYCLECOUNT_CONFIG
    )


@dagster.sensor(
    job=unis_inventory_migrated_job,
    minimum_interval_seconds=constants.FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def unis_inventory_migrated(
    context: dagster.SensorEvaluationContext,
    unis_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for UNIS inventory deliveries."""
    return _unis_migrated_sensor_result(
        context, unis_sftp_resource, _UNIS_INVENTORY_CONFIG
    )


def _unis_migrated_schedule_request(
    context: dagster.ScheduleEvaluationContext,
    unis_sftp_resource: sftp.Resource,
    config: _constants.UNISReportConfig,
) -> Union[dagster.RunRequest, dagster.SkipReason]:
    """Re-requests the oldest unloaded partition for one UNIS report.

    A run key is spent when a run is requested rather than when it succeeds,
    so the sensor will not re-request a partition whose run failed. The
    sensor's whole lookback is covered rather than only the tick's date,
    because a late delivery can be requested for any date in it.

    Skips rather than requesting a partition with no delivery, because
    cycle count does not deliver every day and a request for a date the 3PL
    never sent raises in `find_delivered_file`.

    Args:
        context: The evaluating schedule's context.
        unis_sftp_resource: The UNIS SFTP account.
        config: The report's config.

    Returns:
        A run request for the tick's partition, or a skip.
    """
    skip_reason = _skip_reason_if_either_unis_report_runs(context)
    if skip_reason:
        return skip_reason
    unloaded = _unloaded_partition_keys(context, config)
    if not unloaded:
        return dagster.SkipReason(
            skip_message=(
                f"Every {config.identifier} partition in the last "
                f"{_constants.UNIS_SENSOR_LOOKBACK_DAYS} days has loaded"
            )
        )
    for partition_key in unloaded:
        if _unis_family.delivery_exists(
            context.log, config, unis_sftp_resource, partition_key
        ):
            return dagster.RunRequest(
                run_key=(
                    f"loading_{config.identifier}__manual__{partition_key}"
                ),
                partition_key=partition_key,
            )
    return dagster.SkipReason(
        skip_message=(
            f"No {config.identifier} delivery for {unloaded} in either the "
            "inbox or the archive"
        )
    )


def _unloaded_partition_keys(
    context: dagster.ScheduleEvaluationContext,
    config: _constants.UNISReportConfig,
) -> list[str]:
    """The report's partitions in the lookback that hold no rows yet.

    Args:
        context: The evaluating schedule's context, for the instance.
        config: The report's config.

    Returns:
        The partition keys, oldest first.
    """
    tick_date = context.scheduled_execution_time.date()
    window = [
        (tick_date - datetime.timedelta(days=offset)).isoformat()
        for offset in range(_constants.UNIS_SENSOR_LOOKBACK_DAYS + 1)
    ]
    materialized = context.instance.get_materialized_partitions(
        dagster.AssetKey(f"{config.identifier}_snowflake_table")
    )
    report_partitions_def = _unis_family.partitions_def(config)
    return sorted(
        key
        for key in window
        if key not in materialized
        and report_partitions_def.has_partition_key(key)
    )


@dagster.schedule(
    cron_schedule=_constants.UNIS_CYCLECOUNT_SCHEDULE_CRON,
    job=unis_cyclecount_migrated_job,
    default_status=env_id.default_schedule_status,
)
def unis_cyclecount_migrated_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
    unis_sftp_resource: sftp.Resource,
) -> Union[dagster.RunRequest, dagster.SkipReason]:
    """Daily backstop for the UNIS cycle count job, at 3pm UTC.

    Skips on a day the report has not delivered, which is ordinary for it.
    See `_unis_migrated_schedule_request`.
    """
    return _unis_migrated_schedule_request(
        context, unis_sftp_resource, _UNIS_CYCLECOUNT_CONFIG
    )


@dagster.schedule(
    cron_schedule=_constants.UNIS_INVENTORY_SCHEDULE_CRON,
    job=unis_inventory_migrated_job,
    default_status=env_id.default_schedule_status,
)
def unis_inventory_migrated_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
    unis_sftp_resource: sftp.Resource,
) -> Union[dagster.RunRequest, dagster.SkipReason]:
    """Daily backstop for the UNIS inventory job, at 3:30pm UTC.

    Half an hour after the cycle count backstop, because both read the same
    SFTP account and concurrent reads on it contend.
    """
    return _unis_migrated_schedule_request(
        context, unis_sftp_resource, _UNIS_INVENTORY_CONFIG
    )
