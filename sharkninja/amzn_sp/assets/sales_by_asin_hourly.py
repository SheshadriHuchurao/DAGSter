"""This module contains hourly ASIN-level sales Dagster assets.

The report type is documented by Amazon
<https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#rapid-retail-analytics-sales-report>.
"""

from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.amzn_sp import _reports_api
from sharkninja.amzn_sp.assets import _common
from sharkninja.common import constants, partition_utils

_DATA_SET_DEF: Final = _common.define_data_set("sales_by_asin_hourly")


@dagster.asset(compute_kind=constants.S3, **_common.HOURLY_ASSET_ATTRIBUTES)
def sales_by_asin_hourly_s3(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """Hourly sales data in a compressed CSV format in an S3 bucket."""
    json_records = _common.fetch_hourly_records(
        context, _reports_api.ReportType.SALES_HOURLY
    )
    for partition_key in context.partition_keys:
        compressed_csv = _common.json_to_csv_hourly(
            context.log,
            json_records[partition_key],
            (
                "orderedUnits",
                "orderedRevenue",
            ),
        )
        partition_utils.upload_to_s3(
            partition_key, s3_resource, _DATA_SET_DEF, compressed_csv
        )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[sales_by_asin_hourly_s3],
    **_common.HOURLY_ASSET_ATTRIBUTES,
)
def sales_by_asin_hourly_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Hourly ASIN-level sales data in a Snowflake table."""
    partition_utils.merge_partitions_into_table(
        context, s3_resource, snowflake, _DATA_SET_DEF
    )
