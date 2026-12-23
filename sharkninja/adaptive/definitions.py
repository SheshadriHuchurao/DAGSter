"""In this module is an object containing Oracle ATP database tables
Dagster definitions."""

# isort: skip_file

from typing import Any

from dotenv import load_dotenv

import dagster
from dagster import (
    AssetSelection,
    RunRequest,
    ScheduleDefinition,
)
from sharkninja.adaptive import _constants
from sharkninja.adaptive._constants import PARTITIONS_DEF
from sharkninja.adaptive.assets import (
    adj_opex_compare_report_actuals as adj_opex_comp_rep_act_asset,
)
from sharkninja.adaptive.assets import (
    adj_opex_compare_report_forecast as adj_opex_comp_rep_fcst_asset,
)
from sharkninja.common import definitions as common_definitions
from sharkninja.common import env_id, utils
from sharkninja.common.chrome_browser import ChromeBrowserResource

load_dotenv()
JobLike = Any

_asset_loader = utils.AssetLoader(_constants.ADAPTIVE)
_adj_opex_comp_rep_fcst_assets = _asset_loader.load(
    adj_opex_comp_rep_fcst_asset
)
_adj_opex_comp_rep_act_assets = _asset_loader.load(adj_opex_comp_rep_act_asset)

_adj_opex_comp_rep_fcst_job: Any = dagster.define_asset_job(
    name=str(adj_opex_comp_rep_fcst_asset.DATA_SET_DEF.data_set_name),
    selection=AssetSelection.assets(*_adj_opex_comp_rep_fcst_assets),
    partitions_def=_constants.PARTITIONS_DEF,
)

_adj_opex_comp_rep_act_job: Any = dagster.define_asset_job(
    name=str(adj_opex_comp_rep_act_asset.DATA_SET_DEF.data_set_name),
    selection=AssetSelection.assets(*_adj_opex_comp_rep_act_assets),
    partitions_def=_constants.PARTITIONS_DEF,
)


def _adaptive_etl_schedule_fn(context: dagster.ScheduleEvaluationContext):
    """specifying schedule for run"""
    dt = context.scheduled_execution_time  # timezone-aware
    partition_key = PARTITIONS_DEF.get_partition_key_for_timestamp(
        dt.timestamp()
    )
    yield RunRequest(partition_key=partition_key)


adaptive_adj_opex_fcst_schedule = ScheduleDefinition(
    name="adaptive_adj_opex_fcst_hourly",
    job=_adj_opex_comp_rep_fcst_job,
    cron_schedule="1 * * * *",
    execution_timezone="UTC",
    default_status=env_id.default_schedule_status,
    execution_fn=_adaptive_etl_schedule_fn,
)
adaptive_adj_opex_act_schedule = dagster.ScheduleDefinition(
    name="adaptive_adj_opex_act_hourly",
    job=_adj_opex_comp_rep_act_job,
    cron_schedule="16 * * * *",
    execution_timezone="UTC",
    default_status=env_id.default_schedule_status,
    execution_fn=_adaptive_etl_schedule_fn,
)
defs = dagster.Definitions.merge(
    common_definitions.defs,
    dagster.Definitions(
        assets=[
            *_adj_opex_comp_rep_fcst_assets,
            *_adj_opex_comp_rep_act_assets,
        ],
        jobs=[_adj_opex_comp_rep_fcst_job, _adj_opex_comp_rep_act_job],
        resources={
            "chrome_driver_resource": ChromeBrowserResource(
                aws_access_key=dagster.EnvVar("DAGSTER_AWS_ACCESS_KEY_ID"),
                aws_secret=dagster.EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY"),
                aws_bucket=dagster.EnvVar("DAGSTER_AWS_BUCKET"),
            ),
        },
        schedules=[
            adaptive_adj_opex_fcst_schedule,
            adaptive_adj_opex_act_schedule,
        ],
    ),
)
