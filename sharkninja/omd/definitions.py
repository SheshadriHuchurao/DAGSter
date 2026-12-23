"""Module containing omd Dagster definitions."""

import sys
from pathlib import Path

from dagster_dlt import DagsterDltResource

import dagster as dg
from dagster import JobDefinition
from sharkninja.common import env_id
from sharkninja.omd.assets.main import omd_assets

# Dynamically resolve project root (up 3 levels: definitions.py -> omd -> sharkninja -> root)
# and append it to sys.path so Pylint and Python can locate 'sharkninja'
_PROJECT_ROOT = str(Path(__file__).resolve().parents[2])
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)


# --- JOB DEFINITION ---
omd_job: JobDefinition = dg.define_asset_job(  # type: ignore[assignment]
    name="omd_job",
    selection=dg.AssetSelection.groups("omd"),
)

# --- SCHEDULE DEFINITION ---
omd_schedule = dg.ScheduleDefinition(
    name="omd_schedule",
    job=omd_job,
    cron_schedule="19 2 * * *",  # Runs at 02:19 AM EST (1 hour post-arrival)
    execution_timezone="America/New_York",
    default_status=env_id.default_schedule_status,
)

# --- FINAL DEFINITIONS ---
dlt_res = DagsterDltResource()

defs = dg.Definitions(
    assets=[omd_assets],
    jobs=[omd_job],
    resources={
        "omd_dlt_resource": dlt_res,
    },
    schedules=[omd_schedule],
)
