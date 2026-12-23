"""In this module is an object which contains Dagster definitions."""

import datetime
import uuid

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.amzn_sp import _account_info, _constants
from sharkninja.amzn_sp.assets import (
    inventory_by_asin_daily,
    inventory_by_asin_hourly,
    sales_by_asin_daily,
    sales_by_asin_hourly,
    sales_by_zip,
    traffic_by_asin_daily,
    traffic_by_asin_hourly,
)
from sharkninja.common import env_id
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

_asset_loader = utils.AssetLoader(_constants.AMZN_SP)
_inventory_daily_assets = _asset_loader.load(inventory_by_asin_daily)
_inventory_hourly_assets = _asset_loader.load(inventory_by_asin_hourly)
_sales_daily_assets = _asset_loader.load(sales_by_asin_daily)
_sales_hourly_assets = _asset_loader.load(sales_by_asin_hourly)
_traffic_daily_assets = _asset_loader.load(traffic_by_asin_daily)
_traffic_hourly_assets = _asset_loader.load(traffic_by_asin_hourly)
_sales_by_zip_assets = _asset_loader.load(sales_by_zip)


def _define_asset_job(
    job_name_end: str, assets: list[dagster.AssetsDefinition]
) -> (
    dagster._core.definitions.unresolved_asset_job_definition.UnresolvedAssetJobDefinition
):
    """Defines an asset job."""
    return utils.define_asset_job(_constants.AMZN_SP, job_name_end, assets)


_inventory_daily_job = _define_asset_job(
    "inventory_by_asin_daily", _inventory_daily_assets
)
_inventory_hourly_job = _define_asset_job(
    "inventory_by_asin_hourly", _inventory_hourly_assets
)
_sales_daily_job = _define_asset_job(
    "sales_by_asin_daily", _sales_daily_assets
)
_sales_hourly_job = _define_asset_job(
    "sales_by_asin_hourly", _sales_hourly_assets
)
_traffic_daily_job = _define_asset_job(
    "traffic_by_asin_daily", _traffic_daily_assets
)
_traffic_hourly_job = _define_asset_job(
    "traffic_by_asin_hourly", _traffic_hourly_assets
)
_sales_by_zip_job = _define_asset_job("sales_by_zip", _sales_by_zip_assets)


@dagster.schedule(
    cron_schedule="5 0 * * *",
    job=_inventory_daily_job,
    name=f"{_constants.AMZN_SP}_inventory_daily",
    default_status=env_id.default_schedule_status,
)
def _inventory_daily_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> list[dagster.RunRequest]:
    """Schedule for the inventory job.

    According to Amazon's documentation, "[r]efreshed data is available 72 hours
    after the close of the period. For example, weekly data (Sunday through
    Saturday dataset) is available by the end of the day Tuesday."
    <https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#vendor-inventory-report>.
    """
    return _make_run_requests(context.scheduled_execution_time, "inventory")


_inventory_hourly_schedule = dagster.build_schedule_from_partitioned_job(
    _inventory_hourly_job,
    name=f"{_constants.AMZN_SP}_inventory_hourly",
    # "For inventory, information can be requested five minutes after the close
    # of each hour"
    # <https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#rapid-retail-analytics-inventory-report>.
    # To be safe, we add two minutes of buffer time.
    minute_of_hour=7,
    default_status=env_id.default_schedule_status,
)


@dagster.schedule(
    cron_schedule="0 1 * * *",
    job=_sales_daily_job,
    name=f"{_constants.AMZN_SP}_sales_daily",
    default_status=env_id.default_schedule_status,
)
def _sales_daily_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> list[dagster.RunRequest]:
    """Schedule for the daily sales job.

    According to Amazon's documentation, "[t]he SLA for non-Saturday daily
    reporting periods is 72 hours after the close of the period. If you request
    a report for a reporting period that is not yet available, the report will
    not be generated and `processingStatus` for the report will be FATAL"
    <https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#vendor-sales-report>.
    """
    return _make_run_requests(context.scheduled_execution_time, "sales")


_sales_hourly_schedule = dagster.build_schedule_from_partitioned_job(
    _sales_hourly_job,
    name=f"{_constants.AMZN_SP}_sales_hourly",
    # "Reports can be requested five minutes after the close of each hour."
    # <https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#rapid-retail-analytics-sales-report>.
    # To be safe, and stagger the start time of hourly jobs, we add three
    # minutes of buffer time.
    minute_of_hour=8,
    default_status=env_id.default_schedule_status,
)


@dagster.schedule(
    cron_schedule="0 2 * * *",
    job=_traffic_daily_job,
    name=f"{_constants.AMZN_SP}_traffic_daily",
    default_status=env_id.default_schedule_status,
)
def _traffic_daily_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> list[dagster.RunRequest]:
    """Schedule for the daily traffic job.

    According to Amazon's documentation, "[t]he SLA for non-Saturday daily
    reporting periods is 72 hours after the close of the period"
    <https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#vendor-traffic-report>.
    """
    return _make_run_requests(context.scheduled_execution_time, "traffic")


@dagster.schedule(
    cron_schedule="9 * * * *",
    job=_traffic_hourly_job,
    name=f"{_constants.AMZN_SP}_traffic_hourly",
    default_status=env_id.default_schedule_status,
)
def _traffic_hourly_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> dagster.RunRequest:
    """Schedule for the hourly traffic job.

    According to Amazon's documentation, "[t]raffic data is available
    approximately 65 to 115 minutes after the close of an hour. For example, you
    can request 8:00 AM - 9:00 AM traffic data at 10:05 AM"
    <https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#rapid-retail-analytics-traffic-report>.
    """
    earlier_time = context.scheduled_execution_time - datetime.timedelta(
        minutes=115
    )
    hourly_partition_def = dagster.HourlyPartitionsDefinition(
        start_date="2025-06-01-00:00",
        end_date=earlier_time,
    )
    a_partition_key = hourly_partition_def.get_last_partition_key()
    return dagster.RunRequest(partition_key=a_partition_key)


@dagster.schedule(
    # This schedule runs twice per day in case catching up is needed.
    cron_schedule="0 3,15 * * *",
    job=_sales_by_zip_job,
    name=f"{_constants.AMZN_SP}_sales_by_zip",
    default_status=env_id.default_schedule_status,
)
def _sales_by_zip_schedule(
    context: dagster.ScheduleEvaluationContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> list[dagster.RunRequest]:
    """Schedule for the sales by ZIP code job."""
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, sales_by_zip.DATA_SET_DEF, connection
        )
        snowflake_client.create_and_set_schema()
        results = snowflake_client.execute_domain_script(
            "select_next_date_per_account"
        )
    key_start = f"{_constants.AMZN_SP}_daily_report_type"
    report_type = "sales_by_zip"
    requests = []
    for row in results:
        account_name = row[0]
        snake_case_name = utils.to_snake_case(account_name)
        date_str = row[1].strftime("%Y-%m-%d")
        a_partition_key = dagster.MultiPartitionKey(
            {
                _constants.DATE: date_str,
                _constants.ACCOUNT: snake_case_name,
            }
        )
        request = dagster.RunRequest(
            partition_key=a_partition_key,
            run_key=str(uuid.uuid4()),
            tags={
                key_start: report_type,
                f"{key_start}_account": f"{report_type}_{snake_case_name}",
            },
        )
        requests.append(request)
    return requests


def _make_run_requests(
    scheduled_execution_time: datetime.datetime, report_type: str
) -> list[dagster.RunRequest]:
    """Creates run requests for daily jobs."""
    earlier_time = scheduled_execution_time - datetime.timedelta(hours=48)
    daily_partition_def = dagster.DailyPartitionsDefinition(
        start_date="2025-12-01",
        end_date=earlier_time,
    )
    date_str = daily_partition_def.get_last_partition_key()
    assert date_str
    key_start = f"{_constants.AMZN_SP}_daily_report_type"
    requests = []
    for account in _account_info.ACCOUNTS:
        snake_case_name = utils.to_snake_case(account.name)
        a_partition_key = dagster.MultiPartitionKey(
            {
                _constants.DATE: date_str,
                _constants.ACCOUNT: snake_case_name,
            }
        )
        request = dagster.RunRequest(
            partition_key=a_partition_key,
            run_key=a_partition_key,
            # The tags empower us to impose concurrency limits in the Dagster
            # deployment's settings
            # <https://sharkninja.dagster.cloud/prod/deployment/settings>.
            # For example, there we can put the following:
            #
            #   concurrency:
            #     runs:
            #       tag_concurrency_limits:
            #         - key: amzn_sp_daily_report_type
            #           value:
            #             applyLimitPerUniqueValue: true
            #           limit: 3
            #         - key: amzn_sp_daily_report_type_account
            #           value:
            #             applyLimitPerUniqueValue: true
            #           limit: 1
            #
            # The first limit above allows, at any given time, only 3 runs total of
            # the daily sales job. This prevents the daily Amazon SP job runs
            # from blocking other Dagster job runs (due to the deployment's
            # overall concurrent-run limit `max_concurrent_runs`).
            #
            # The second limit allows, at any given time, only 1 run of the
            # daily sales job per account. This prevents a single account from
            # occupying multiple of the 3 daily sales job slots.
            tags={
                key_start: report_type,
                f"{key_start}_account": f"{report_type}_{snake_case_name}",
            },
        )
        requests.append(request)
    return requests


defs = dagster.Definitions(
    assets=[
        *_inventory_daily_assets,
        *_inventory_hourly_assets,
        *_sales_daily_assets,
        *_sales_hourly_assets,
        *_traffic_daily_assets,
        *_traffic_hourly_assets,
        *_sales_by_zip_assets,
    ],
    jobs=[
        _inventory_daily_job,
        _inventory_hourly_job,
        _sales_daily_job,
        _sales_hourly_job,
        _traffic_daily_job,
        _traffic_hourly_job,
        _sales_by_zip_job,
    ],
    schedules=[
        _inventory_daily_schedule,
        _inventory_hourly_schedule,
        _sales_daily_schedule,
        _sales_hourly_schedule,
        _traffic_daily_schedule,
        _traffic_hourly_schedule,
        _sales_by_zip_schedule,
    ],
)
