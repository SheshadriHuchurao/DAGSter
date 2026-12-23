"""In this module are the Metro sensors, one per report."""

import datetime
from typing import Union

import dagster
from sharkninja.common import constants, sftp
from sharkninja.third_party_logistics import _sftp_automation
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    deliveries,
    jobs,
    loads,
    partitions,
)


def lookback(today: datetime.date) -> list[datetime.date]:
    """The partition dates a tick on `today` considers, oldest first.

    Older history is a backfill. A date outside the partitions, e.g. from a
    mistyped year, is left out: Dagster would reject the whole tick over it.
    """
    dates = partitions.partitions_def()
    return [
        date
        for offset in range(metro_constants.SENSOR_LOOKBACK_DAYS, -1, -1)
        if dates.has_partition_key(
            (date := today - datetime.timedelta(days=offset)).isoformat()
        )
    ]


def delivered_files(
    context: Union[
        dagster.SensorEvaluationContext, dagster.ScheduleEvaluationContext
    ],
    config: metro_constants.MetroReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> tuple[dict[str, loads.Files], frozenset[str]]:
    """Each date with a settled delivery and its files, and every file seen,
    over one connection."""
    with deliveries.one_connection(
        context.log, multiple_sftp_resource
    ) as session:
        listing = deliveries.list_deliveries(context.log, config, session)
    return (
        {
            date.isoformat(): loads.as_files(found)
            for date, found in listing.by_date.items()
        },
        listing.present,
    )


def _sensor_result(
    context: dagster.SensorEvaluationContext,
    config: metro_constants.MetroReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """One report's sensor result: a run for the oldest partition not yet
    requested, so the account guard holds the rest back until it ends.

    The run key is the partition and its files' names, sizes and mtimes,
    so a file added to or resent for a loaded date runs the date again,
    and archiving one does not.
    """
    skip_reason = jobs.skip_reason_if_the_account_is_busy(context)
    if skip_reason:
        return skip_reason
    today = datetime.datetime.now(tz=datetime.timezone.utc).date()
    delivered, _ = delivered_files(context, config, multiple_sftp_resource)
    files = {
        date.isoformat(): delivered[date.isoformat()]
        for date in lookback(today)
        if date.isoformat() in delivered
    }
    return _sftp_automation.oldest_unrequested(
        context,
        config.identifier,
        _sftp_automation.sensor_result(
            context,
            config.identifier,
            list(files),
            run_key_suffix=lambda partition_key: loads.fingerprint(
                files[partition_key]
            ),
        ),
    )


@dagster.sensor(
    job=jobs.metro_d2c_cyclecount_migrated_job,
    minimum_interval_seconds=constants.FIVE_MINUTES,
    default_status=metro_constants.DEFAULT_SENSOR_STATUS,
)
def metro_d2c_cyclecount_migrated(
    context: dagster.SensorEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for Metro D2C cycle count deliveries."""
    return _sensor_result(
        context, metro_constants.D2C_CYCLECOUNT_CONFIG, multiple_sftp_resource
    )


@dagster.sensor(
    job=jobs.metro_rtl_cyclecount_migrated_job,
    minimum_interval_seconds=constants.FIVE_MINUTES,
    default_status=metro_constants.DEFAULT_SENSOR_STATUS,
)
def metro_rtl_cyclecount_migrated(
    context: dagster.SensorEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for Metro retail cycle count deliveries."""
    return _sensor_result(
        context, metro_constants.RTL_CYCLECOUNT_CONFIG, multiple_sftp_resource
    )


@dagster.sensor(
    job=jobs.metro_inventory_migrated_job,
    minimum_interval_seconds=constants.FIVE_MINUTES,
    default_status=metro_constants.DEFAULT_SENSOR_STATUS,
)
def metro_inventory_migrated(
    context: dagster.SensorEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for Metro inventory deliveries."""
    return _sensor_result(
        context, metro_constants.INVENTORY_CONFIG, multiple_sftp_resource
    )
