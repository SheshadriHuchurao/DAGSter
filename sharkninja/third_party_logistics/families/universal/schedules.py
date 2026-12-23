"""In this module are the Universal backstop schedules, one per report.

A sensor's run key is spent on request, so a partition whose run failed is
never re-requested by the sensor. The backstop re-requests every partition
in the lookback whose files differ from those it last loaded, so none ages
out of the window unrecovered.
"""

import datetime
from typing import Union

import dagster
from sharkninja.common import env_id, sftp
from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)
from sharkninja.third_party_logistics.families.universal import (
    deliveries,
    jobs,
    partitions,
)


def loaded_digest(
    context: dagster.ScheduleEvaluationContext,
    identifier: str,
    partition_key: str,
) -> Union[str, None]:
    """The files fingerprint a partition last loaded, or `None`."""
    records = context.instance.fetch_materializations(
        dagster.AssetRecordsFilter(
            asset_key=dagster.AssetKey(f"{identifier}_snowflake_table"),
            asset_partitions=[partition_key],
        ),
        limit=1,
    ).records
    if not records or records[0].asset_materialization is None:
        return None
    digest = records[0].asset_materialization.metadata.get(
        universal_constants.FILES_DIGEST
    )
    return None if digest is None else str(digest.value)


def _schedule_requests(
    context: dagster.ScheduleEvaluationContext,
    config: universal_constants.UniversalReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """One report's backstop requests: dates whose files are not loaded."""
    skip_reason = jobs.skip_reason_if_either_report_runs(context)
    if skip_reason:
        return skip_reason
    tick_date = context.scheduled_execution_time.date()
    earliest = tick_date - datetime.timedelta(
        days=universal_constants.SENSOR_LOOKBACK_DAYS
    )
    report_partitions = partitions.partitions_def()
    requests = []
    for date, found in sorted(
        deliveries.deliveries_by_date(
            context.log, config, multiple_sftp_resource, earliest
        ).items()
    ):
        partition_key = date.isoformat()
        digest = deliveries.files_digest(found)
        if (
            date > tick_date
            or not report_partitions.has_partition_key(partition_key)
            or loaded_digest(context, config.identifier, partition_key)
            == digest
        ):
            continue
        requests.append(
            dagster.RunRequest(
                # The tick date is in the key, so a partition that fails
                # again is retried again on the next day's tick.
                run_key=(
                    f"loading_{config.identifier}__backstop_"
                    f"{tick_date.isoformat()}__{partition_key}__{digest}"
                ),
                partition_key=partition_key,
            )
        )
    if not requests:
        return dagster.SkipReason(
            skip_message=(
                f"No unloaded {config.identifier} delivery since "
                f"{earliest.isoformat()}"
            )
        )
    return requests


@dagster.schedule(
    cron_schedule=universal_constants.INVENTORY_SCHEDULE_CRON,
    job=jobs.universal_inventory_migrated_job,
    default_status=env_id.default_schedule_status,
)
def universal_inventory_migrated_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """Daily backstop for the Universal inventory job."""
    return _schedule_requests(
        context, universal_constants.INVENTORY_CONFIG, multiple_sftp_resource
    )


@dagster.schedule(
    cron_schedule=universal_constants.CYCLECOUNT_SCHEDULE_CRON,
    job=jobs.universal_cyclecount_migrated_job,
    default_status=env_id.default_schedule_status,
)
def universal_cyclecount_migrated_additional_schedule(
    context: dagster.ScheduleEvaluationContext,
    multiple_sftp_resource: sftp.Resource,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """Daily backstop for the Universal cycle count job."""
    return _schedule_requests(
        context, universal_constants.CYCLECOUNT_CONFIG, multiple_sftp_resource
    )
