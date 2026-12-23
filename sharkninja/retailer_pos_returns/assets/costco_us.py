"""Costco US assets."""

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import sftp
from sharkninja.retailer_pos_returns.assets import costco

config = costco.Config("us")


@dagster.asset(partitions_def=config.partitions_def)
def costco_us_snowflake(
    context: dagster.AssetExecutionContext,
    retailer_pos_returns_sftp: sftp.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Costco US deduction notices in Snowflake tables."""
    costco.pipe(
        context,
        retailer_pos_returns_sftp,
        s3_resource,
        snowflake,
        config,
    )
