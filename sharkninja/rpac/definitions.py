"""Dagster definitions for the RPAC warehouse pallet scanning-events pipeline.

The `snowflake` and `new_s3_resource` resources are provided by the shared
`sharkninja.common` definitions and merged in at the top level
(`sharkninja/definitions.py`), so they are not redeclared here. The Anexya
source-bucket credentials are read directly from environment variables inside
the assets (see `assets/scan_events.py::_source_s3_client`).

One asset per Anexya folder is built by the factory in `assets/scan_events.py`
(`folder_assets`); all share the `rpac` group and one job/schedule.
"""

import dagster
from sharkninja.common import division, env_id, utils

from . import _constants
from .assets.scan_events import folder_assets

rpac_scan_events_job = utils.define_asset_job(
    division.DomainName(_constants.GROUP_NAME),
    "scan_events_job",
    folder_assets,
)

rpac_scan_events_schedule = dagster.ScheduleDefinition(
    name="rpac_scan_events_schedule",
    job=rpac_scan_events_job,
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    assets=[*folder_assets],
    jobs=[rpac_scan_events_job],
    schedules=[rpac_scan_events_schedule],
)
