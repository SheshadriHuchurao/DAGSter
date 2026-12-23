"""Module containing havas_edge_spyne Dagster definitions."""

from dagster_dlt import DagsterDltResource

import dagster as dg
from sharkninja.common import env_id
from sharkninja.havas_edge.assets.main import havas_edge_spyne_assets

# --- JOB DEFINITION ---
# pylint: disable=assignment-from-no-return
havas_edge_spyne_job = dg.define_asset_job(
    name="havas_edge_spyne_job",
    selection=dg.AssetSelection.groups("Havas_edge_spyne"),
)

# --- SCHEDULE DEFINITION ---
# Havas Edge drops the daily snapshot at 09:00 Paris time (CET/CEST). We load at
# 03:30 US Eastern, which is well after the drop has landed in S3.
havas_edge_schedule = dg.ScheduleDefinition(
    name="havas_edge_schedule",
    job=havas_edge_spyne_job,
    cron_schedule="30 3 * * *",
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

# --- FINAL DEFINITIONS ---
dlt_res = DagsterDltResource()

defs = dg.Definitions(
    assets=[havas_edge_spyne_assets],
    jobs=[havas_edge_spyne_job],
    resources={
        "havas_dlt_resource": dlt_res,
    },
    schedules=[havas_edge_schedule],
)
