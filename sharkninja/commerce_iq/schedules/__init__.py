"""In this modules are schedules for commerce_iq data."""

from dagster import ScheduleDefinition

from ..jobs import commerce_iq_data_sync_job

commerce_iq_daily_update_schedule = ScheduleDefinition(
    job=commerce_iq_data_sync_job, cron_schedule="42 */2 * * *"
)
