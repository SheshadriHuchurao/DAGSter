"""In this module are the Universal sensors, one per report."""

import datetime
from typing import Union

import dagster
from sharkninja.common import constants, env_id, sftp
from sharkninja.third_party_logistics import _sftp_automation
from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)
from sharkninja.third_party_logistics.families.universal import (
    deliveries,
    jobs,
    partitions,
)


def earliest_date_a_tick_considers() -> datetime.date:
    """The oldest date a tick requests; older history is a backfill."""
    today = datetime.datetime.now(tz=datetime.timezone.utc).date()
    return max(
        datetime.date.fromisoformat(universal_constants.PARTITION_START_DATE),
        today
        - datetime.timedelta(days=universal_constants.SENSOR_LOOKBACK_DAYS),
    )


def _partition_digests(
    context: dagster.SensorEvaluationContext,
    config: universal_constants.UniversalReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> dict[str, str]:
    """Every partition in the lookback with a delivery, and its files'
    fingerprint."""
    report_partitions = partitions.partitions_def()
    return {
        date.isoformat(): deliveries.files_digest(found)
        for date, found in sorted(
            deliveries.deliveries_by_date(
                context.log,
                config,
                multiple_sftp_resource,
                earliest_date_a_tick_considers(),
            ).items()
        )
        # A name with a mistyped year has no partition, and Dagster would
        # reject the whole tick's result over it.
        if report_partitions.has_partition_key(date.isoformat())
    }


def _sensor_result(
    context: dagster.SensorEvaluationContext,
    config: universal_constants.UniversalReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """One report's sensor result: the oldest delivery not yet requested.

    The run key carries the date's files, so a file added to a date that
    has loaded, or resent, gets a run of its own.
    """
    skip_reason = jobs.skip_reason_if_either_report_runs(context)
    if skip_reason:
        return skip_reason
    digests = _partition_digests(context, config, multiple_sftp_resource)
    return _sftp_automation.oldest_unrequested(
        context,
        config.identifier,
        _sftp_automation.sensor_result(
            context,
            config.identifier,
            list(digests),
            run_key_suffix=digests.__getitem__,
        ),
    )


@dagster.sensor(
    job=jobs.universal_inventory_migrated_job,
    minimum_interval_seconds=constants.FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def universal_inventory_migrated(
    context: dagster.SensorEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for Universal inventory deliveries."""
    return _sensor_result(
        context, universal_constants.INVENTORY_CONFIG, multiple_sftp_resource
    )


@dagster.sensor(
    job=jobs.universal_cyclecount_migrated_job,
    minimum_interval_seconds=constants.FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def universal_cyclecount_migrated(
    context: dagster.SensorEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for Universal cycle count deliveries."""
    return _sensor_result(
        context, universal_constants.CYCLECOUNT_CONFIG, multiple_sftp_resource
    )
