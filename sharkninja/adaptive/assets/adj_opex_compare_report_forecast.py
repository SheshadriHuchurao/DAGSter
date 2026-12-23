"""download Adaptive Adj. Opex Compare Report Region and Month
and ingest data into snowflake.
"""

import pathlib
from datetime import datetime
from typing import Final, Optional, cast

import dagster_snowflake
import pandas as pd

# import pendulum as pdl
from dagster_aws import s3

import dagster
from dagster import AssetIn, AssetKey
from sharkninja.adaptive import _constants
from sharkninja.adaptive.resources import (
    download_adaptive_report as adaptive_report,
)
from sharkninja.common import constants, division, partition_utils
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

DATA_SET_DEF: Final = division.PartitionedDataSetDef(
    _constants.ADAPTIVE,
    "adj_open_comp_reg_mon_rpt_forecast",
)

from sharkninja.adaptive.resources.download_adaptive_report import (
    AdaptiveReportRequest,
)

# pylint: disable=R0801
REPORT_NAME = "Adj. OpEx Comparison Retrieve (By Month & Geo)"


def _opex_forecast_partition_dt(
    context: dagster.AssetExecutionContext,
) -> datetime:
    """Get partition datetime"""
    tw = _constants.PARTITIONS_DEF.time_window_for_partition_key(
        context.partition_key
    )
    return tw.start


def _opex_forecast_build_request(dt: datetime) -> AdaptiveReportRequest:
    return AdaptiveReportRequest(
        report_name=REPORT_NAME,
        level_value=adaptive_report.current_month_forecast_value(dt),
        version_1=adaptive_report.previous_month_forecast_value(dt),
        version_2=adaptive_report.current_month_forecast_value(dt),
    )


@dagster.asset(
    partitions_def=_constants.PARTITIONS_DEF,
    required_resource_keys={"chrome_driver_resource"},
)
def opex_forecast_login(context: dagster.AssetExecutionContext) -> None:
    """Step 1: login to Adaptive."""
    partition_dt = _opex_forecast_partition_dt(context)

    req = _opex_forecast_build_request(partition_dt)

    adaptive_report.run_adaptive_report(
        req_report=req,
        context=context,
        chrome_driver=context.resources.chrome_driver_resource,
        stop_after="login",
    )


@dagster.asset(
    partitions_def=_constants.PARTITIONS_DEF,
    required_resource_keys={"chrome_driver_resource"},
    deps=[opex_forecast_login],
)
def opex_forecast_open_report(context: dagster.AssetExecutionContext) -> None:
    """Step to run report"""

    partition_dt = _opex_forecast_partition_dt(context)
    req = _opex_forecast_build_request(partition_dt)

    adaptive_report.run_adaptive_report(
        req_report=req,
        context=context,
        chrome_driver=context.resources.chrome_driver_resource,
        stop_after="open_report",
    )


@dagster.asset(
    partitions_def=_constants.PARTITIONS_DEF,
    required_resource_keys={"chrome_driver_resource"},
    deps=[opex_forecast_open_report],
)
def opex_forecast_set_filters(context: dagster.AssetExecutionContext) -> None:
    """Step 3: set level + versions."""
    partition_dt = _opex_forecast_partition_dt(context)
    req = _opex_forecast_build_request(partition_dt)

    adaptive_report.run_adaptive_report(
        req_report=req,
        context=context,
        chrome_driver=context.resources.chrome_driver_resource,
        stop_after="set_filters",
    )


@dagster.asset(
    partitions_def=_constants.PARTITIONS_DEF,
    required_resource_keys={"chrome_driver_resource"},
    deps=[opex_forecast_set_filters],
)
def opex_forecast_download_report_file(
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """Step to download report"""

    partition_dt = _opex_forecast_partition_dt(context)
    req = _opex_forecast_build_request(partition_dt)

    adaptive_report.delete_existing_report_file()
    downloaded = adaptive_report.run_adaptive_report(
        req_report=req,
        context=context,
        chrome_driver=context.resources.chrome_driver_resource,
        stop_after="run_download",
    )
    assert downloaded is not None
    return downloaded


@dagster.asset(
    partitions_def=_constants.PARTITIONS_DEF,
    ins={
        "download_file_path": AssetIn(
            key=AssetKey("opex_forecast_download_report_file")
        )
    },
)
def opex_fcst_reg_gzipped(
    context: dagster.AssetExecutionContext,
    download_file_path: pathlib.Path,
) -> pathlib.Path:
    """A Opex Compare report file gzipped."""
    adaptive_report.delete_existing_report_file()

    context.log.info(f"download adaptive file: {download_file_path}")

    download_file_path = cast(pathlib.Path, download_file_path.resolve())

    context.log.debug(
        f"Converting Adj Opex Compare Report  `{download_file_path}` to CSV"
    )
    excel_df = pd.read_excel(
        download_file_path,
        sheet_name="Report Data",
        skiprows=1,
    )
    excel_df_column_renamed = excel_df.rename(
        columns={
            "Versions": "versions",
            "Levels": "levels",
            "Function_Income_Statement": "function_income_statement",
            "Accounts": "accounts",
            "Cost_Center": "cost_center",
            "Brand_Level_1": "brand_level_1",
            "Jan_2023": "jan_2023",
            "Feb_2023": "feb_2023",
            "Mar_2023": "mar_2023",
            "Apr_2023": "apr_2023",
            "May_2023": "may_2023",
            "Jun_2023": "jun_2023",
            "Jul_2023": "jul_2023",
            "Aug_2023": "aug_2023",
            "Sep_2023": "sep_2023",
            "Oct_2023": "oct_2023",
            "Nov_2023": "nov_2023",
            "Dec_2023": "dec_2023",
            "Jan_2024": "jan_2024",
            "Feb_2024": "feb_2024",
            "Mar_2024": "mar_2024",
            "Apr_2024": "apr_2024",
            "May_2024": "may_2024",
            "Jun_2024": "jun_2024",
            "Jul_2024": "jul_2024",
            "Aug_2024": "aug_2024",
            "Sep_2024": "sep_2024",
            "Oct_2024": "oct_2024",
            "Nov_2024": "nov_2024",
            "Dec_2024": "dec_2024",
            "Jan_2025": "jan_2025",
            "Feb_2025": "feb_2025",
            "Mar_2025": "mar_2025",
            "Apr_2025": "apr_2025",
            "May_2025": "may_2025",
            "Jun_2025": "jun_2025",
            "Jul_2025": "jul_2025",
            "Aug_2025": "aug_2025",
            "Sep_2025": "sep_2025",
            "Oct_2025": "oct_2025",
            "Nov_2025": "nov_2025",
            "Dec_2025": "dec_2025",
        }
    )

    adj_opex_comp_csv_path = download_file_path.with_suffix(
        division.COMPRESSED_CSV
    )
    context.log.info(f"CSV file path: {adj_opex_comp_csv_path}")
    excel_df_column_renamed.to_csv(
        adj_opex_comp_csv_path, index=False, compression="gzip"
    )
    context.log.info(f"GZIP file path: {adj_opex_comp_csv_path}")
    return adj_opex_comp_csv_path


@dagster.asset(
    compute_kind=constants.S3,
    partitions_def=_constants.PARTITIONS_DEF,
    ins={
        "adj_opex_comp_gzip_path": AssetIn(
            key=AssetKey("opex_fcst_reg_gzipped")
        )
    },
)
def copy_opex_fcst_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    adj_opex_comp_gzip_path: Optional[pathlib.Path],
) -> None:
    """copy Adj Opex Compare Report data file in an S3 bucket."""
    context.log.info(
        f"copying gzip file to S3. file: {adj_opex_comp_gzip_path}"
    )
    partition_def = partition_utils.build_partition_def(
        DATA_SET_DEF, context.partition_key
    )
    context.log.info(
        f"copying gzip file to S3. partition_def: {partition_def}"
    )

    if adj_opex_comp_gzip_path is None:
        raise dagster.Failure(
            "Upstream asset output path is None. "
            "This usually means the schedule is not materializing "
            "`adj_opex_compare_month_reg_gzipped` for this partition, "
            "or the upstream step failed/skipped."
        )

    utils.upload_file_to_s3(
        s3_resource,
        partition_def,
        cast(pathlib.Path, adj_opex_comp_gzip_path),
    )
    context.log.info("copying gzip file to S3 completed.")


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_constants.PARTITIONS_DEF,
    deps=[copy_opex_fcst_s3_bucket],
)
def load_opex_fcst_snowflake(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """ingest Adj Opex Compare Report data in a Snowflake table."""
    partition_def = partition_utils.build_partition_def(
        DATA_SET_DEF, context.partition_key
    )

    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, DATA_SET_DEF, connection
        )
        context.log.info(f"snowflake connection {connection}")
        snowflake_client.copy_file_into_table(
            _constants.ADJ_OPEX_COMPARE_REGION_MONTH_FORECAST, partition_def
        )
