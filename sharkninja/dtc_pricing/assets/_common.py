"""This package contains code shared across this package."""

from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import division
from sharkninja.common import snowflake as sn_snowflake

COUNTRY: Final = "COUNTRY"
CURRENCY_CODE: Final = "CURRENCY_CODE"


def copy_into_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
    data_set_def: division.UnpartitionedDataSetDef,
) -> None:
    """Copies a file from an S3 bucket into a Snowflake table."""
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, data_set_def, connection
        )
        snowflake_client.create_table_declare_schema()
        snowflake_client.copy_into_table_loaded_time()
