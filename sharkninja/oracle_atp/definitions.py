"""In this module is an object containing Oracle ATP database tables
Dagster definitions."""

import datetime
from typing import Any

from dotenv import load_dotenv

import dagster
from dagster import ScheduleDefinition, define_asset_job
from sharkninja.common import env_id, utils
from sharkninja.common.oracle_atp import OracleATPResource
from sharkninja.oracle_atp import _constants

# isort: off
from sharkninja.oracle_atp.assets import (
    oracle_atp_to_snowflake as oracle_atp_asset,
)
from sharkninja.oracle_atp.resources.oracle_atp_table import (
    oracle_atp_table_name_resource,
)

# isort: on

load_dotenv()

JobLike = Any

_asset_loader = utils.AssetLoader(_constants.ORACLE_ATP)
_oracle_atp_assets = _asset_loader.load(oracle_atp_asset)

_oracle_atp_resources = {
    "oracle_atp": OracleATPResource(
        aws_access_key=dagster.EnvVar("DAGSTER_AWS_ACCESS_KEY_ID"),
        aws_secret=dagster.EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY"),
        aws_bucket=dagster.EnvVar("DAGSTER_AWS_BUCKET"),
        oracle_dsn=dagster.EnvVar("ORACLE_ATP_DSN"),
        oracle_atp_wallet_bucket=dagster.EnvVar(
            "AWS_S3_ORACLE_ATP_BUCKET_NAME"
        ),
        oracle_user=dagster.EnvVar("ORACLE_ATP_USER_NAME"),
        oracle_password=dagster.EnvVar("ORACLE_ATP_PASSWORD"),
        oracle_wallet_password=dagster.EnvVar("ORACLE_ATP_WALLET_PASSWORD"),
    ),
    "oracle_atp_table_name": oracle_atp_table_name_resource,
}


def _asset_job_for_table(tbl: str) -> JobLike:
    """Create a per-table job that injects the table name via resource config."""
    table_job_name = f"oracle_atp_load_{tbl.lower()}"
    return define_asset_job(
        name=table_job_name,
        selection=_oracle_atp_assets,
        partitions_def=_constants.PARTITIONS_DEF,
        config={
            "resources": {
                "oracle_atp_table_name": {"config": {"table_name": tbl}}
            }
        },
    )


def _schedule_for_job(
    atp_table_job: dagster.JobDefinition,
) -> ScheduleDefinition:
    """The hourly schedule of one table job."""

    @dagster.schedule(
        name=f"{atp_table_job.name}_hourly",
        cron_schedule=_constants.SCHEDULE_CRON,
        job=atp_table_job,
        execution_timezone=_constants.PARTITIONS_DEF.timezone,
        default_status=env_id.default_schedule_status,
    )
    def _schedule(
        context: dagster.ScheduleEvaluationContext,
    ) -> dagster.RunRequest | dagster.SkipReason:
        """Loads the last complete hour. It skips a tick while the previous
        run loads, so a long first load does not start a second full load."""
        skip_reason = utils.skip_reason_if_job_running(
            context, atp_table_job.name
        )
        if skip_reason:
            return skip_reason
        tick = context.scheduled_execution_time or datetime.datetime.now(
            datetime.UTC
        )
        partition_key = (
            _constants.PARTITIONS_DEF.get_partition_key_for_timestamp(
                (tick - datetime.timedelta(hours=1)).timestamp()
            )
        )
        return dagster.RunRequest(
            partition_key=partition_key, run_key=partition_key
        )

    return _schedule


_oracle_atp_jobs: list[dagster.JobDefinition] = []
_oracle_atp_schedules: list[ScheduleDefinition] = []

for _table_name in _constants.ORACLE_TABLE_NAMES:
    _table_job = _asset_job_for_table(_table_name)
    _oracle_atp_jobs.append(_table_job)
    _oracle_atp_schedules.append(_schedule_for_job(_table_job))


defs = dagster.Definitions(
    assets=_oracle_atp_assets,
    resources=_oracle_atp_resources,
    jobs=_oracle_atp_jobs,
    schedules=_oracle_atp_schedules,
)
