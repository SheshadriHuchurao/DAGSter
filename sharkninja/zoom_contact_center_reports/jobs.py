"""Jobs and schedules for Zoom Contact Center assets."""

from dagster import (
    DefaultScheduleStatus,
    build_schedule_from_partitioned_job,
    define_asset_job,
)
from sharkninja.common import env_id
from sharkninja.zoom_contact_center_reports.assets import (
    zoom_historic_agent_timecard_to_s3_csv,
    zoom_historic_engagement_to_s3_csv,
    zoom_load_historic_agent_timecard_to_snowflake,
    zoom_load_historic_engagement_to_snowflake,
)
from sharkninja.zoom_contact_center_reports.assets.common import _PARTITIONS

# False positive - dagster functions do return values but pylint doesn't detect them
# pylint: disable=assignment-from-no-return

zoom_historic_engagement_job = define_asset_job(
    "zoom_historic_engagement_dataset_job",
    selection=[
        zoom_historic_engagement_to_s3_csv,
        zoom_load_historic_engagement_to_snowflake,
    ],
    partitions_def=_PARTITIONS,
)

zoom_historic_engagement_daily_schedule = build_schedule_from_partitioned_job(
    job=zoom_historic_engagement_job,
    name="zoom_historic_engagement_dataset_daily",
    hour_of_day=6,
    minute_of_hour=0,
    default_status=getattr(
        env_id,
        "default_schedule_status",
        DefaultScheduleStatus.RUNNING,
    ),
)

zoom_historic_agent_timecard_job = define_asset_job(
    "zoom_historic_agent_timecard_dataset_job",
    selection=[
        zoom_historic_agent_timecard_to_s3_csv,
        zoom_load_historic_agent_timecard_to_snowflake,
    ],
    partitions_def=_PARTITIONS,
)

zoom_historic_agent_timecard_daily_schedule = (
    build_schedule_from_partitioned_job(
        job=zoom_historic_agent_timecard_job,
        name="zoom_historic_agent_timecard_dataset_daily",
        hour_of_day=6,
        minute_of_hour=30,
        default_status=getattr(
            env_id,
            "default_schedule_status",
            DefaultScheduleStatus.RUNNING,
        ),
    )
)

__all__ = [
    "zoom_historic_engagement_job",
    "zoom_historic_engagement_daily_schedule",
    "zoom_historic_agent_timecard_job",
    "zoom_historic_agent_timecard_daily_schedule",
]
