"""In this package are Dagster assets."""

import snowflake.connector
from dagster_snowflake import SnowflakeResource

from dagster import AssetExecutionContext, asset

from .. import _constants

# pylint: disable=line-too-long


def gen_query(source_table, destination_table):
    """generate create or replace table query"""
    return f"""create or replace table {destination_table} as (select * from {source_table});"""


@asset(group_name=_constants.GROUP_NAME)
def boomerang_commerce(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies data from BOOMERANG_COMMERCE into DATA_LAKE"""

    table_sync_dict = [
        {
            "source_table": "BOOMERANG_COMMERCE.ARAMUS.FINAL_SNS_DATA",
            "destination_table": "commerce_iq.FINAL_SNS_DATA",
        },
        {
            "source_table": "BOOMERANG_COMMERCE.BRANDS_BASE.V2_INVENTORY_HEALTH_MERGED",
            "destination_table": "commerce_iq.V2_INVENTORY_HEALTH_MERGED",
        },
        {
            "source_table": "BOOMERANG_COMMERCE.BRANDS_CUBES.REVENUE_LOST_METRICS",
            "destination_table": "commerce_iq.REVENUE_LOST_METRICS",
        },
        {
            "source_table": "BOOMERANG_COMMERCE.BRANDS_CUBES.SALES_DASHBOARD_WIDGET_DATA",
            "destination_table": "commerce_iq.SALES_DASHBOARD_WIDGET_DATA",
        },
        {
            "source_table": "BOOMERANG_COMMERCE.BRANDS_CUBES.V2_CLIENT_WORKBENCH_FULL_CATALOGUE_LATEST_COMP_DATA",
            "destination_table": "commerce_iq.V2_CLIENT_WORKBENCH_FULL_CATALOGUE_LATEST_COMP_DATA",
        },
        {
            "source_table": "BOOMERANG_COMMERCE.MARKETSHARE_CUBES.MS_ASIN_WEEKLY_COMBINED_SHARE_DATA",
            "destination_table": "commerce_iq.MS_ASIN_WEEKLY_COMBINED_SHARE_DATA",
        },
        {
            "source_table": "BOOMERANG_COMMERCE.MARKETSHARE_CUBES.MS_ESTIMATIONS_METADATA",
            "destination_table": "commerce_iq.MS_ESTIMATIONS_METADATA",
        },
    ]
    _create_tables(context, snowflake_us, table_sync_dict)


@asset(group_name=_constants.GROUP_NAME)
def boomerang_commerce_ca(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies data from BOOMERANG_COMMERCE_CA into DATA_LAKE"""

    table_sync_dict = [
        {
            "source_table": "BOOMERANG_COMMERCE_CA.MARKETSHARE_CUBES.MS_ASIN_WEEKLY_COMBINED_SHARE_DATA",
            "destination_table": "commerce_iq.MS_ASIN_WEEKLY_COMBINED_SHARE_DATA_CA",
        },
        {
            "source_table": "BOOMERANG_COMMERCE_CA.MARKETSHARE_CUBES.MS_ESTIMATIONS_METADATA",
            "destination_table": "commerce_iq.MS_ESTIMATIONS_METADATA_CA",
        },
    ]
    _create_tables(context, snowflake_us, table_sync_dict)


def _create_tables(
    context: AssetExecutionContext,
    snowflake_us: SnowflakeResource,
    table_sync_dict: list[dict[str, str]],
) -> None:
    with snowflake_us.get_connection() as conn:
        context.log.info(f"Creating tables in database {conn.database}")
        cursor = conn.cursor()
        for q in table_sync_dict:
            context.log.info(f"Creating table {q['destination_table']}")
            cursor.execute(
                gen_query(q["source_table"], q["destination_table"])
            )
            context.log.info(cursor.fetchall()[0][0])
            try:
                cursor.execute(
                    f"select max(feed_date) from {q['destination_table']};"
                )
                context.log.info(
                    f"Max feed_date in {q['destination_table']}: {cursor.fetchall()[0][0]}"
                )
            except snowflake.connector.errors.ProgrammingError as error:
                # Not every table has the column `feed_date`
                context.log.warning(
                    f"Could not read max(feed_date) for {q['destination_table']}: {error}"
                )
