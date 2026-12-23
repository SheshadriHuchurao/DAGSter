"""In this package are Dagster assets."""

from dagster_snowflake import SnowflakeResource

from dagster import AssetExecutionContext, asset

from .. import _constants
from . import _helpers

# pylint: disable=line-too-long


@asset(group_name=_constants.GROUP_NAME)
def yipit_data(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies data from
    FDDKJIL_KVB16233_YIPITDATA_DELIVERY_INDIGOMOUNTAIN_SHARE.YIPITDATA
    into DATA_LAKE"""

    with snowflake_us.get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("select current_database(), current_schema()")
        row = cursor.fetchone()
        if row is None:
            raise RuntimeError(
                "Failed to fetch current database and schema from Snowflake"
            )
        current_database, current_schema = row

    context.log.info(
        "Reading Yipit data from Snowflake source: %s",
        _constants.YIPIT_SOURCE_TABLE,
    )
    context.log.info(
        "Writing Yipit data to Snowflake target: %s.%s",
        current_database,
        _constants.YIPIT_TARGET_TABLE,
    )
    context.log.info(
        "Using Snowflake connection: database=%s schema=%s",
        current_database,
        current_schema,
    )

    _helpers.sync_table(
        context,
        snowflake_us,
        _constants.YIPIT_SOURCE_TABLE,
        _constants.YIPIT_TARGET_TABLE,
    )


@asset(group_name=_constants.GROUP_NAME)
def trackstreet_data(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies data from
    https://app.snowflake.com/mwbtllw/sharkninja/#/data/databases/TRACKSTREET_SN/schemas/POC/view/SHARKNINJA_PRICING
    into DATA_LAKE"""

    _helpers.sync_table(
        context,
        snowflake_us,
        "TRACKSTREET_SN.POC.SHARKNINJA_PRICING",
        "trackstreet.SHARKNINJA_PRICING",
    )


@asset(group_name=_constants.GROUP_NAME)
def contact_email_activity(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies CONTACT_EMAIL_ACTIVITY into LISTRAK_NA"""
    _helpers.sync_table(
        context,
        snowflake_us,
        "NDDJUUF_LISTRAK_US_EAST_VA_SNOWFLAKE_SHARKNINJA_DATA_SHARE.SHARKNINJA.CONTACT_EMAIL_ACTIVITY",
        "LISTRAK_NA.CONTACT_EMAIL_ACTIVITY",
    )


@asset(group_name=_constants.GROUP_NAME)
def contact_email_aggregate(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies CONTACT_EMAIL_AGGREGATE into LISTRAK_NA"""
    _helpers.sync_table(
        context,
        snowflake_us,
        "NDDJUUF_LISTRAK_US_EAST_VA_SNOWFLAKE_SHARKNINJA_DATA_SHARE.SHARKNINJA.CONTACT_EMAIL_AGGREGATE",
        "LISTRAK_NA.CONTACT_EMAIL_AGGREGATE",
    )


@asset(group_name=_constants.GROUP_NAME)
def email_subscriber_activity(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies EMAIL_SUBSCRIBER_ACTIVITY into LISTRAK_NA"""
    _helpers.sync_table(
        context,
        snowflake_us,
        "NDDJUUF_LISTRAK_US_EAST_VA_SNOWFLAKE_SHARKNINJA_DATA_SHARE.SHARKNINJA.EMAIL_SUBSCRIBER_ACTIVITY",
        "LISTRAK_NA.EMAIL_SUBSCRIBER_ACTIVITY",
    )


@asset(group_name=_constants.GROUP_NAME)
def email_unsubscribe_activity(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies EMAIL_UNSUBSCRIBE_ACTIVITY into LISTRAK_NA"""
    _helpers.sync_table(
        context,
        snowflake_us,
        "NDDJUUF_LISTRAK_US_EAST_VA_SNOWFLAKE_SHARKNINJA_DATA_SHARE.SHARKNINJA.EMAIL_UNSUBSCRIBE_ACTIVITY",
        "LISTRAK_NA.EMAIL_UNSUBSCRIBE_ACTIVITY",
    )


@asset(group_name=_constants.GROUP_NAME)
def sms_activity(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies SMS_ACTIVITY into LISTRAK_NA"""
    _helpers.sync_table(
        context,
        snowflake_us,
        "NDDJUUF_LISTRAK_US_EAST_VA_SNOWFLAKE_SHARKNINJA_DATA_SHARE.SHARKNINJA.SMS_ACTIVITY",
        "LISTRAK_NA.SMS_ACTIVITY",
    )


@asset(group_name=_constants.GROUP_NAME)
def sms_opt_outs(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies SMS_OPT_OUTS into LISTRAK_NA"""
    _helpers.sync_table(
        context,
        snowflake_us,
        "NDDJUUF_LISTRAK_US_EAST_VA_SNOWFLAKE_SHARKNINJA_DATA_SHARE.SHARKNINJA.SMS_OPT_OUTS",
        "LISTRAK_NA.SMS_OPT_OUTS",
    )


@asset(group_name=_constants.GROUP_NAME)
def sms_opt_ins(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies SMS_OPT_INS into LISTRAK_NA"""
    _helpers.sync_table(
        context,
        snowflake_us,
        "NDDJUUF_LISTRAK_US_EAST_VA_SNOWFLAKE_SHARKNINJA_DATA_SHARE.SHARKNINJA.SMS_OPT_INS",
        "LISTRAK_NA.SMS_OPT_INS",
    )


@asset(group_name=_constants.GROUP_NAME)
def salesforce_qa_sync(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies data from RBB92105_PROD1CDP1ACCOUNT1_SNOWFLAKE_QA_00DDV000003LOVWMAY
    into salesforce_qa in DATA_LAKE (Snowflake US)"""
    _helpers.sync_table_smart(
        context=context,
        snowflake_resource=snowflake_us,
        source_db=_constants.SALESFORCE_QA_SOURCE_DB,
        source_schema=_constants.SALESFORCE_QA_SOURCE_SCHEMA,
        target_schema=_constants.SALESFORCE_QA_TARGET_SCHEMA,
        table_names=_constants.SALESFORCE_QA_TABLE_NAMES,
    )


@asset(group_name=_constants.GROUP_NAME)
def salesforce_prod_sync(
    context: AssetExecutionContext, snowflake_us: SnowflakeResource
):
    """Copies data from RBB92105_PROD1CDP1ACCOUNT1_SNOWFLAKE_PROD_00DHS000008NIDIMAE
    into salesforce_prod in DATA_LAKE (Snowflake US)"""
    _helpers.sync_table_smart(
        context=context,
        snowflake_resource=snowflake_us,
        source_db=_constants.SALESFORCE_PROD_SOURCE_DB,
        source_schema=_constants.SALESFORCE_PROD_SOURCE_SCHEMA,
        target_schema=_constants.SALESFORCE_PROD_TARGET_SCHEMA,
        table_names=_constants.SALESFORCE_PROD_TABLE_NAMES,
    )
