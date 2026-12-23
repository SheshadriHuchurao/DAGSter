"""This module contains daily ASIN-level traffic Dagster assets.

The report type is documented by Amazon
<https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#vendor-traffic-report>.
"""

from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.amzn_sp import _constants
from sharkninja.amzn_sp.assets import _common
from sharkninja.common import constants

_DATA_SET_DEF: Final = _common.define_data_set("traffic_by_asin_daily")
_DAILY_STRAIGHT_COPY_FIELD_NAMES: Final = (
    _common.REGION,
    _common.COUNTRY,
    _common.MARKETPLACE_ID,
    _constants.ACCOUNT,
    _common.ASIN,
)


@dagster.asset(compute_kind=constants.S3, **_common.DAILY_ASSET_ATTRIBUTES)
def traffic_by_asin_daily_s3(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """Daily traffic data in a compressed CSV format in an S3 bucket."""
    json_records = _common.fetch_traffic_records(context)
    account_name = _common.extract_snake_case_account_name(context)
    date_range = _common.extract_date_range(context)
    for date in date_range.dates:
        compressed_csv = _common.json_to_csv(
            context.log,
            json_records[date],
            ("glanceViews",),
            (),
            straight_copy_field_names=_DAILY_STRAIGHT_COPY_FIELD_NAMES,
        )
        _common.upload_to_s3(
            s3_resource, _DATA_SET_DEF, account_name, date, compressed_csv
        )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[traffic_by_asin_daily_s3],
    **_common.DAILY_ASSET_ATTRIBUTES,
)
def traffic_by_asin_daily_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Daily ASIN-level traffic data in a Snowflake table."""
    _common.merge_partitions_into_table(
        context, s3_resource, snowflake, _DATA_SET_DEF
    )
