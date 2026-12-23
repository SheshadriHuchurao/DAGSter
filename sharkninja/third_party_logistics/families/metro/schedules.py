"""In this module are the Metro backstop schedules, one per report.

A sensor's run key is spent on request, so a partition whose run failed is
never re-requested by the sensor. The backstop re-requests every partition
in the sensor's lookback with a file new or resent since its load, or a
loaded file no longer delivered.
"""

from typing import Union

import dagster
from sharkninja.common import sftp
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    jobs,
    loads,
    sensors,
)


def _schedule_requests(
    context: dagster.ScheduleEvaluationContext,
    config: metro_constants.MetroReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """One report's backstop requests: partitions whose load is behind their
    delivery."""
    skip_reason = jobs.skip_reason_if_the_account_is_busy(context)
    if skip_reason:
        return skip_reason
    tick_date = context.scheduled_execution_time.date()
    delivered, present = sensors.delivered_files(
        context, config, multiple_sftp_resource
    )
    if not present:
        context.log.warning(
            f"{config.identifier}: the SFTP listing is empty, so no loaded "
            "file is treated as orphaned this tick"
        )
    stale = []
    for date in sensors.lookback(tick_date):
        partition_key = date.isoformat()
        loaded = loads.loaded_files(
            context.instance, config.identifier, partition_key
        )
        # A date whose file vanished is run again, so its failing check
        # stays visible while in the lookback.
        # An empty listing would orphan every loaded file at once.
        if loads.changed(delivered.get(partition_key, {}), loaded) or (
            bool(present) and loads.orphaned(loaded, present)
        ):
            stale.append(partition_key)
    if not stale:
        window = sensors.lookback(tick_date)
        return dagster.SkipReason(
            skip_message=(
                f"Every {config.identifier} partition from "
                f"{window[0].isoformat()} to {window[-1].isoformat()} is "
                "loaded as delivered"
            )
        )
    return [
        dagster.RunRequest(
            # The tick date is in the key, so a partition that fails again
            # is retried again on the next day's tick.
            run_key=(
                f"loading_{config.identifier}__backstop_"
                f"{tick_date.isoformat()}__{partition_key}"
            ),
            partition_key=partition_key,
        )
        for partition_key in stale
    ]


@dagster.schedule(
    cron_schedule=metro_constants.D2C_CYCLECOUNT_SCHEDULE_CRON,
    job=jobs.metro_d2c_cyclecount_migrated_job,
    default_status=metro_constants.DEFAULT_SCHEDULE_STATUS,
    # Agrees with the sensors' UTC "today" whatever the deployment's zone.
    execution_timezone="UTC",
)
def metro_d2c_cyclecount_migrated_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """Daily backstop for the Metro D2C cycle count job."""
    return _schedule_requests(
        context, metro_constants.D2C_CYCLECOUNT_CONFIG, multiple_sftp_resource
    )


@dagster.schedule(
    cron_schedule=metro_constants.RTL_CYCLECOUNT_SCHEDULE_CRON,
    job=jobs.metro_rtl_cyclecount_migrated_job,
    default_status=metro_constants.DEFAULT_SCHEDULE_STATUS,
    # Agrees with the sensors' UTC "today" whatever the deployment's zone.
    execution_timezone="UTC",
)
def metro_rtl_cyclecount_migrated_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """Daily backstop for the Metro retail cycle count job."""
    return _schedule_requests(
        context, metro_constants.RTL_CYCLECOUNT_CONFIG, multiple_sftp_resource
    )


@dagster.schedule(
    cron_schedule=metro_constants.INVENTORY_SCHEDULE_CRON,
    job=jobs.metro_inventory_migrated_job,
    default_status=metro_constants.DEFAULT_SCHEDULE_STATUS,
    # Agrees with the sensors' UTC "today" whatever the deployment's zone.
    execution_timezone="UTC",
)
def metro_inventory_migrated_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """Daily backstop for the Metro inventory job."""
    return _schedule_requests(
        context, metro_constants.INVENTORY_CONFIG, multiple_sftp_resource
    )
