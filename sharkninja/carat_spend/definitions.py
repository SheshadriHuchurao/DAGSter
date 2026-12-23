"""Module containing carat_spend Dagster definitions."""

from dagster_dlt import DagsterDltResource

import dagster as dg
from dagster import JobDefinition  # 1. Add this import
from sharkninja.carat_spend.assets.main import carat_spend_assets

# --- JOB DEFINITION ---
# 2. Add the : JobDefinition type hint below
carat_spend_job: JobDefinition = dg.define_asset_job(  # type: ignore[assignment]
    name="carat_spend_job",
    selection=dg.AssetSelection.groups("Carat_spend"),
)

# --- SCHEDULE DEFINITION ---
# Carat Spend drops the daily snapshot at 09:00 Paris time (CET/CEST). We load at
# 03:01 US Eastern, which is well after the drop has landed in S3.
carat_spend_schedule = dg.ScheduleDefinition(
    name="carat_spend_schedule",
    job=carat_spend_job,
    cron_schedule="30 3 * * *",
    execution_timezone="America/New_York",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

# --- FINAL DEFINITIONS ---
dlt_res = DagsterDltResource()

defs = dg.Definitions(
    assets=[carat_spend_assets],
    jobs=[carat_spend_job],
    resources={
        "carat_dlt_resource": dlt_res,
    },
    schedules=[carat_spend_schedule],
)
