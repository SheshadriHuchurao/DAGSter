"""In this module is an object which contains the GfK Dagster definitions."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, cast

from dagster_aws import s3

import dagster
from dagster import define_asset_job
from sharkninja.common import env_id
from sharkninja.gfk import _constants, _startrack_portal
from sharkninja.gfk.assets import monthly, weekly
from sharkninja.gfk.resources._utils import gfk_report_resource

_weekly_assets = dagster.load_assets_from_modules(
    [weekly], group_name=_constants.WEEKLY_GROUP_NAME
)
_monthly_assets_by_report: list[tuple[dict[str, Any], list[Any]]] = [
    (report, monthly.build_monthly_assets_for_report(report))
    for report in _constants.MONTHLY_REPORT_LIST
]
_monthly_assets = [
    asset
    for _report, assets_for_report in _monthly_assets_by_report
    for asset in assets_for_report
]
_gfk_s3_resource = s3.S3Resource(
    region_name=dagster.EnvVar("AWS_DEFAULT_REGION"),
    aws_access_key_id=dagster.EnvVar("DAGSTER_AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=dagster.EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY"),
)


def _define_asset_job(job_name_end: str, assets: Sequence[object]) -> Any:
    """Define an asset job for the provided assets."""
    return define_asset_job(
        name=f"{_constants.GFK}_{job_name_end}",
        selection=cast(Any, assets),
    )


_weekly_job = _define_asset_job("weekly", _weekly_assets)
_weekly_schedule = dagster.ScheduleDefinition(
    job=_weekly_job,
    cron_schedule="0 1 * * *",
    execution_timezone="UTC",
    default_status=env_id.default_schedule_status,
)

_gfk_resources: dict[str, Any] = {
    "startrack_portal": _startrack_portal.Resource(
        api_key=dagster.EnvVar("STARTRACK_PORTAL_KEY")
    ),
    "gfk_s3_resource": _gfk_s3_resource,
    "gfk_report": gfk_report_resource,
}


def _monthly_job_for_report(
    report_cfg: dict[str, Any], report_asset_defs: Sequence[object]
) -> Any:
    """Create a per-report monthly job for one distinct asset chain."""
    safe_name = monthly.get_report_safe_name(report_cfg)

    return define_asset_job(
        name=f"gfk_monthly_{safe_name}",
        selection=cast(Any, report_asset_defs),
        partitions_def=_constants.PARTITIONS_DEF,
    )


def _schedule_for_monthly_job(job_def: Any) -> Any:
    """Build a schedule that runs at 01:00 UTC daily.

    This picks data for whichever month is last available,
    not exactly monthly partition.
    """

    @dagster.schedule(
        name=f"{job_def.name}_schedule",
        job=job_def,
        cron_schedule="0 1 * * *",  # At 01:00 UTC daily
        execution_timezone="UTC",
        default_status=env_id.default_schedule_status,
    )
    def schedule_fn(
        context: dagster.ScheduleEvaluationContext,
    ):
        # Each run re-downloads the full report from GFK and loads whatever
        # data is available at that point. Running the same partition multiple
        # times per month ensures late-published country/period data (e.g.,
        # GFK publishes FR Feb data on Mar 19) gets picked up by a later run
        # within the same month.
        partition_key = _constants.PARTITIONS_DEF.get_last_partition_key()
        if partition_key is None:
            return dagster.SkipReason("No partition available yet")
        context.log.info(f"Running partition {partition_key}")
        return dagster.RunRequest(partition_key=partition_key)

    return schedule_fn


_monthly_jobs: list[Any] = []
_monthly_schedules: list[Any] = []

for report, assets_for_report in _monthly_assets_by_report:
    monthly_job = _monthly_job_for_report(report, assets_for_report)
    _monthly_jobs.append(monthly_job)
    _monthly_schedules.append(_schedule_for_monthly_job(monthly_job))


defs = dagster.Definitions(
    assets=[*_weekly_assets, *_monthly_assets],
    resources=_gfk_resources,
    jobs=[_weekly_job, *_monthly_jobs],
    schedules=[_weekly_schedule, *_monthly_schedules],
)
