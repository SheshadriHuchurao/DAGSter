"""In this module is an object which contains the Domo Dagster definitions."""

import dagster
from dagster import DefaultScheduleStatus, load_assets_from_package_module
from sharkninja.common import env_id

from . import _constants
from . import assets as project_assets
from .jobs import (
    domo_black_friday_daily_pos_job,
    domo_carrier_pickup_job,
    domo_emea_distributor_sell_through_job,
    domo_emea_pos_formatted_job,
    domo_fedex_invoices_job,
    domo_narvar_historical_shipment_job,
    domo_shipping_label_job,
    domo_the_hub_dataset_job,
    domo_us_weekly_store_pos_job,
)

all_assets = load_assets_from_package_module(
    project_assets, group_name=_constants.GROUP_NAME
)


defs = dagster.Definitions(
    assets=all_assets,
    jobs=[
        domo_the_hub_dataset_job,
        domo_emea_pos_formatted_job,
        domo_emea_distributor_sell_through_job,
        domo_us_weekly_store_pos_job,
        domo_fedex_invoices_job,
        domo_black_friday_daily_pos_job,
        domo_narvar_historical_shipment_job,
        domo_shipping_label_job,
        domo_carrier_pickup_job,
    ],
    schedules=[
        dagster.ScheduleDefinition(
            name="domo_daily",
            job_name="domo_the_hub_dataset_job",
            cron_schedule="0 6 * * *",
            # run every 2 hours, except during the morning rush in est, run every hour
            execution_timezone="America/New_York",
        ),
        dagster.ScheduleDefinition(
            name="domo_us_weekly_store_pos_daily",
            job_name="domo_us_weekly_store_pos_job",
            cron_schedule="0 2 * * *",
            execution_timezone="America/New_York",
            default_status=DefaultScheduleStatus.STOPPED,
        ),
        dagster.ScheduleDefinition(
            name="domo_emea_pos_formatted_daily",
            job_name="domo_emea_pos_formatted_job",
            cron_schedule="0 0,6,12,18 * * *",
            execution_timezone="America/New_York",
            default_status=env_id.default_schedule_status,
        ),
        dagster.ScheduleDefinition(
            name="domo_emea_distributor_sell_through_daily",
            job_name="domo_emea_distributor_sell_through_job",
            cron_schedule="0 0,6,12,18 * * *",
            execution_timezone="America/New_York",
            default_status=env_id.default_schedule_status,
        ),
        dagster.ScheduleDefinition(
            name="domo_fedex_invoices_every_6_hours",
            job_name="domo_fedex_invoices_job",
            cron_schedule="0 */6 * * *",
            # Run every 6 hours at minute 0 (00:00, 06:00, 12:00, 18:00)
            default_status=DefaultScheduleStatus.STOPPED,
            execution_timezone="America/New_York",
        ),
        dagster.ScheduleDefinition(
            job_name="domo_black_friday_daily_pos_job",
            # run every 1 hour
            cron_schedule="30 * * * *",
            execution_timezone="America/New_York",
            default_status=getattr(
                env_id,
                "default_schedule_status",
                DefaultScheduleStatus.RUNNING,
            ),
            name="domo_black_friday_pos_daily",
        ),
        dagster.ScheduleDefinition(
            job_name="domo_narvar_historical_shipment_job",
            # run on Monday mornings at 5am EST - once a week
            cron_schedule="0 5 * * 1",
            execution_timezone="America/New_York",
            default_status=DefaultScheduleStatus.STOPPED,
            name="domo_narvar_historical_shipment",
        ),
        dagster.ScheduleDefinition(
            job_name="domo_shipping_label_job",
            # run once daily at 3am EST
            cron_schedule="0 3 * * *",
            execution_timezone="America/New_York",
            default_status=DefaultScheduleStatus.STOPPED,
            name="domo_shipping_label_daily",
        ),
        dagster.ScheduleDefinition(
            job_name="domo_carrier_pickup_job",
            # run once daily at 4am EST
            cron_schedule="0 4 * * *",
            execution_timezone="America/New_York",
            default_status=DefaultScheduleStatus.STOPPED,
            name="domo_carrier_pickup_daily",
        ),
    ],
)
