"""Definitions for Zoom Contact Center assets, jobs, and schedules."""

import dagster as dg
from sharkninja.zoom_contact_center_reports.assets import (
    zoom_historic_agent_timecard_to_s3_csv,
    zoom_historic_engagement_to_s3_csv,
    zoom_load_historic_agent_timecard_to_snowflake,
    zoom_load_historic_engagement_to_snowflake,
)
from sharkninja.zoom_contact_center_reports.jobs import (
    zoom_historic_agent_timecard_daily_schedule,
    zoom_historic_agent_timecard_job,
    zoom_historic_engagement_daily_schedule,
    zoom_historic_engagement_job,
)
from sharkninja.zoom_contact_center_reports.resources import (
    resources as resource_defs,
)

defs = dg.Definitions.merge(
    resource_defs(),
    dg.Definitions(
        assets=[
            zoom_historic_agent_timecard_to_s3_csv,
            zoom_historic_engagement_to_s3_csv,
            zoom_load_historic_agent_timecard_to_snowflake,
            zoom_load_historic_engagement_to_snowflake,
        ],
        jobs=[
            zoom_historic_agent_timecard_job,
            zoom_historic_engagement_job,
        ],
        schedules=[
            zoom_historic_agent_timecard_daily_schedule,
            zoom_historic_engagement_daily_schedule,
        ],
    ),
)
