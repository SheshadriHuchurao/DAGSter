"""Dagster definitions for the Haus project."""

from dagster import Definitions, ScheduleDefinition
from sharkninja.common import env_id, utils

from . import _constants
from .assets import experiments, past_performance, plan_scenarios

all_assets = [
    experiments.haus_experiments_fetch,
    experiments.haus_experiments_in_s3,
    experiments.haus_experiments_snowflake_stage,
    experiments.haus_load_experiments_to_snowflake,
]

# Use the common helper (not raw dagster.define_asset_job) so the job gets the
# standard domain-prefixed name ("haus_ingest") and the `domain` tag.
haus_job = utils.define_asset_job(
    _constants.DOMAIN,
    "ingest",
    all_assets,
)

# Daily pull. Haus readouts settle over the experiment's life, so each run
# appends a fresh snapshot of the full set; history is kept per experiment_id
# (order by _loaded_at to see how a readout evolved).
haus_schedule = ScheduleDefinition(
    name="haus_daily_schedule",
    job=haus_job,
    cron_schedule="0 0 * * *",
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)

plan_scenarios_assets = utils.AssetLoader(_constants.DOMAIN).load(
    plan_scenarios
)

haus_plan_scenarios_job = utils.define_asset_job(
    _constants.DOMAIN,
    "plan_scenarios",
    plan_scenarios_assets,
)

# Weekly: each plan window covers whole weeks, so a daily run would repeat it.
haus_plan_scenarios_schedule = ScheduleDefinition(
    name="haus_plan_scenarios_weekly_schedule",
    job=haus_plan_scenarios_job,
    cron_schedule="0 6 * * 1",
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)

past_performance_assets = utils.AssetLoader(_constants.DOMAIN).load(
    past_performance
)

haus_past_performance_job = utils.define_asset_job(
    _constants.DOMAIN,
    "past_performance",
    past_performance_assets,
)

# Weekly: each window covers whole weeks, so a daily run would repeat it.
# Monday 07:00, an hour after the 06:00 plan scenarios run.
haus_past_performance_schedule = ScheduleDefinition(
    name="haus_past_performance_weekly_schedule",
    job=haus_past_performance_job,
    cron_schedule="0 7 * * 1",
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)

defs = Definitions(
    assets=[*all_assets, *plan_scenarios_assets, *past_performance_assets],
    jobs=[haus_job, haus_plan_scenarios_job, haus_past_performance_job],
    schedules=[
        haus_schedule,
        haus_plan_scenarios_schedule,
        haus_past_performance_schedule,
    ],
)
