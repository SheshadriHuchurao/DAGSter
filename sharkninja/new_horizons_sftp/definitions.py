"""Dagster definitions for the New Horizons SFTP pipeline.

Loads four New Horizons Oracle exports from SFTP into their typed Snowflake
tables. OPEN_PO, PO_DETAILS and THIRTEEN_WEEK_PLAN run on the legacy hourly
cadence; WEEKS_OF_SUPPLY runs once daily at 23:00 ET and merges (upserts) to
retain history. The ``new_s3_resource`` and ``snowflake`` resources are provided
by ``sharkninja.common.definitions`` when merged into the SharkNinja code
location; this module only adds its own SFTP resource.
"""

import dagster
from dagster import EnvVar, ScheduleDefinition
from sharkninja.common import env_id, sftp, utils

from . import _constants
from .assets import (
    open_po,
    po_details,
    thirteen_week_plan,
    weeks_of_supply,
)

# Daily sources (legacy hourly cadence, truncate+COPY).
daily_assets = [
    open_po.nh_sftp_open_po_to_snowflake,
    po_details.nh_sftp_po_details_to_snowflake,
    thirteen_week_plan.nh_sftp_thirteen_week_plan_to_snowflake,
]
# Weeks of Supply: daily at 23:00 ET, merges to retain history.
weeks_of_supply_assets = [
    weeks_of_supply.nh_sftp_weeks_of_supply_to_snowflake,
]
all_assets = daily_assets + weeks_of_supply_assets

# Use the common helper (not raw dagster.define_asset_job) so each job gets the
# standard domain-prefixed name and the `domain` tag, matching the rest of the
# repo (e.g. sharkninja/haus/definitions.py). The nh_sftp_* names are
# deliberately distinct so nothing here collides with a standalone New Horizon
# Daily code location.
nh_sftp_job = utils.define_asset_job(
    _constants.DOMAIN,
    "ingest",
    daily_assets,
)
nh_sftp_weeks_of_supply_job = utils.define_asset_job(
    _constants.DOMAIN,
    "weeks_of_supply",
    weeks_of_supply_assets,
)

nh_sftp_schedule = ScheduleDefinition(
    name="nh_sftp_schedule",
    job=nh_sftp_job,
    cron_schedule=_constants.CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)
nh_sftp_weeks_of_supply_schedule = ScheduleDefinition(
    name="nh_sftp_weeks_of_supply_schedule",
    job=nh_sftp_weeks_of_supply_job,
    cron_schedule=_constants.LAST_HOUR_OF_DAY_CRON,
    execution_timezone=_constants.WEEKS_OF_SUPPLY_TIMEZONE,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    assets=all_assets,
    jobs=[nh_sftp_job, nh_sftp_weeks_of_supply_job],
    schedules=[nh_sftp_schedule, nh_sftp_weeks_of_supply_schedule],
    resources={
        _constants.SFTP_RESOURCE_KEY: sftp.Resource(
            host=_constants.SFTP_HOST,
            username=EnvVar(_constants.SFTP_USER_ENV_VAR),
            password=EnvVar(_constants.SFTP_PASSWORD_ENV_VAR),
        ),
    },
)
