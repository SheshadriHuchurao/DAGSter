"""In this modules are schedules for yipit data."""

from dagster import ScheduleDefinition
from sharkninja.common import env_id

from ..jobs import (
    listrak_full_sync_job,
    salesforce_prod_data_sync_job,
    salesforce_qa_data_sync_job,
    trackstreet_data_sync_job,
    yipit_data_sync_job,
)

yipit_daily_update_schedule = ScheduleDefinition(
    job=yipit_data_sync_job, cron_schedule="0 0 * * *"
)

trackstreet_daily_update_schedule = ScheduleDefinition(
    job=trackstreet_data_sync_job,
    cron_schedule="37 * * * *",
)

listrak_daily_update_schedule = ScheduleDefinition(
    job=listrak_full_sync_job,
    cron_schedule="0 7 * * *",
)

salesforce_qa_update_schedule = ScheduleDefinition(
    job=salesforce_qa_data_sync_job, cron_schedule="0 1 * * *"
)

salesforce_prod_update_schedule = ScheduleDefinition(
    job=salesforce_prod_data_sync_job,
    cron_schedule="*/15 * * * *",
    default_status=env_id.default_schedule_status,
)
