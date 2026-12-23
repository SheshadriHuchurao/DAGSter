"""In this module are the Motivational sensors, one per report."""

import datetime
from typing import Union

import dagster
from sharkninja.common import constants, env_id, sftp
from sharkninja.third_party_logistics import _sftp_automation
from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)
from sharkninja.third_party_logistics.families.motivational import (
    deliveries,
    jobs,
    partitions,
)


def earliest_date_a_tick_considers() -> datetime.date:
    """The oldest date a tick requests; older history is a backfill."""
    today = datetime.datetime.now(tz=datetime.timezone.utc).date()
    return max(
        datetime.date.fromisoformat(
            motivational_constants.PARTITION_START_DATE
        ),
        today
        - datetime.timedelta(days=motivational_constants.SENSOR_LOOKBACK_DAYS),
    )


def _partition_keys(
    context: dagster.SensorEvaluationContext,
    config: motivational_constants.MotivationalReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> list[dagster.MultiPartitionKey]:
    """Every partition in the lookback with a settled delivery, oldest date
    first, so the tick requests the oldest."""
    earliest = earliest_date_a_tick_considers()
    date_partitions = partitions.date_partitions_def()
    return [
        partitions.partition_key(date, merchant_id)
        for date, merchant_id in sorted(
            (date, merchant_id)
            for merchant_id in config.merchants.accepted
            for date in deliveries.delivered_dates(
                context.log, config, multiple_sftp_resource, merchant_id
            )
            # A name with a mistyped year has no partition, and Dagster
            # would reject the whole tick's result over it.
            if date >= earliest
            and date_partitions.has_partition_key(date.isoformat())
        )
    ]


def _sensor_result(
    context: dagster.SensorEvaluationContext,
    config: motivational_constants.MotivationalReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """One report's sensor result: the oldest delivery not yet requested."""
    skip_reason = jobs.skip_reason_if_either_report_runs(context)
    if skip_reason:
        return skip_reason
    deliveries.undeclared_merchant_ids(
        context.log, config, multiple_sftp_resource
    )
    return _sftp_automation.oldest_unrequested(
        context,
        config.identifier,
        _sftp_automation.sensor_result(
            context,
            config.identifier,
            _partition_keys(context, config, multiple_sftp_resource),
        ),
    )


@dagster.sensor(
    job=jobs.motivational_cyclecount_migrated_job,
    minimum_interval_seconds=constants.FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def motivational_cyclecount_migrated(
    context: dagster.SensorEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for Motivational cycle count deliveries."""
    return _sensor_result(
        context,
        motivational_constants.CYCLECOUNT_CONFIG,
        multiple_sftp_resource,
    )


@dagster.sensor(
    job=jobs.motivational_inventory_migrated_job,
    minimum_interval_seconds=constants.FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def motivational_inventory_migrated(
    context: dagster.SensorEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """Checks the SFTP site for Motivational inventory deliveries."""
    return _sensor_result(
        context,
        motivational_constants.INVENTORY_CONFIG,
        multiple_sftp_resource,
    )
