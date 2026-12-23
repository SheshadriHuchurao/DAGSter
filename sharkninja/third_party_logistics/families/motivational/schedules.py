"""In this module are the Motivational backstop schedules, one per report.

A sensor's run key is spent on request, so a partition whose run failed is
never re-requested by the sensor. The backstop re-requests every partition
in the lookback that has a delivery but no rows yet, so none ages out of
the window unrecovered.
"""

import datetime
from typing import Union

import dagster
from sharkninja.common import env_id, sftp
from sharkninja.third_party_logistics import _sftp_automation
from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)
from sharkninja.third_party_logistics.families.motivational import (
    deliveries,
    jobs,
    partitions,
)


def _window(tick_date: datetime.date) -> list[datetime.date]:
    """The dates a backstop checks, newest first.

    Starts the day before the tick, since a file lands the day after its
    date.
    """
    newest = tick_date - datetime.timedelta(
        days=motivational_constants.DELIVERY_LAGS_ITS_DATE_BY_DAYS
    )
    date_partitions = partitions.date_partitions_def()
    return [
        date
        for offset in range(motivational_constants.SENSOR_LOOKBACK_DAYS)
        if date_partitions.has_partition_key(
            (date := newest - datetime.timedelta(days=offset)).isoformat()
        )
    ]


def _schedule_requests(
    context: dagster.ScheduleEvaluationContext,
    config: motivational_constants.MotivationalReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """One report's backstop requests: unloaded partitions with a delivery."""
    skip_reason = jobs.skip_reason_if_either_report_runs(context)
    if skip_reason:
        return skip_reason
    tick_date = context.scheduled_execution_time.date()
    window = _window(tick_date)
    unloaded = set(
        _sftp_automation.unloaded_partition_keys(
            context,
            config.identifier,
            [
                str(partitions.partition_key(date, merchant_id))
                for merchant_id in config.merchants.accepted
                for date in window
            ],
        )
    )
    requests = []
    for merchant_id in config.merchants.accepted:
        delivered = deliveries.delivered_dates(
            context.log, config, multiple_sftp_resource, merchant_id
        )
        for date in sorted(delivered.intersection(window)):
            partition_key = partitions.partition_key(date, merchant_id)
            if str(partition_key) not in unloaded:
                continue
            requests.append(
                dagster.RunRequest(
                    # The tick date is in the key, so a partition that fails
                    # again is retried again on the next day's tick.
                    run_key=(
                        f"loading_{config.identifier}__backstop_"
                        f"{tick_date.isoformat()}__{partition_key}"
                    ),
                    partition_key=partition_key,
                )
            )
    if not requests:
        return dagster.SkipReason(
            skip_message=(
                f"No unloaded {config.identifier} delivery in the "
                f"{len(window)} days before {tick_date.isoformat()}"
            )
        )
    return requests


@dagster.schedule(
    cron_schedule=motivational_constants.CYCLECOUNT_SCHEDULE_CRON,
    job=jobs.motivational_cyclecount_migrated_job,
    default_status=env_id.default_schedule_status,
)
def motivational_cyclecount_migrated_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """Daily backstop for the Motivational cycle count job."""
    return _schedule_requests(
        context,
        motivational_constants.CYCLECOUNT_CONFIG,
        multiple_sftp_resource,
    )


@dagster.schedule(
    cron_schedule=motivational_constants.INVENTORY_SCHEDULE_CRON,
    job=jobs.motivational_inventory_migrated_job,
    default_status=env_id.default_schedule_status,
)
def motivational_inventory_migrated_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """Daily backstop for the Motivational inventory job."""
    return _schedule_requests(
        context,
        motivational_constants.INVENTORY_CONFIG,
        multiple_sftp_resource,
    )
