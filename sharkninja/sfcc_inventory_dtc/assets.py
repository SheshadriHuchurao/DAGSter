"""Assets for truncating and loading SFCC DTC inventory into Snowflake."""

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants
from sharkninja.sfcc_inventory_common import inventory_loader

from . import _constants


@dagster.asset(
    compute_kind=constants.SNOWFLAKE, group_name=_constants.GROUP_NAME
)
def sfcc_inventory_ca(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """SFCC Canada inventory loaded into Snowflake."""

    inventory_loader.load_region_inventory(
        context,
        s3_resource,
        snowflake,
        _build_spec(_constants.CA_FILE_NAME, _constants.CA_TABLE_NAME),
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE, group_name=_constants.GROUP_NAME
)
def sfcc_inventory_mx(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """SFCC Mexico inventory loaded into Snowflake."""

    inventory_loader.load_region_inventory(
        context,
        s3_resource,
        snowflake,
        _build_spec(_constants.MX_FILE_NAME, _constants.MX_TABLE_NAME),
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE, group_name=_constants.GROUP_NAME
)
def sfcc_inventory_us(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """SFCC US inventory loaded into Snowflake."""

    inventory_loader.load_region_inventory(
        context,
        s3_resource,
        snowflake,
        _build_spec(_constants.US_FILE_NAME, _constants.US_TABLE_NAME),
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE, group_name=_constants.GROUP_NAME
)
def sfcc_inventory_tiktok_mx(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """SFCC Mexico TikTok Shop marketplace inventory loaded into Snowflake."""

    inventory_loader.load_region_inventory(
        context,
        s3_resource,
        snowflake,
        _build_spec(
            _constants.TIKTOK_MX_FILE_NAME, _constants.TIKTOK_MX_TABLE_NAME
        ),
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE, group_name=_constants.GROUP_NAME
)
def sfcc_inventory_tiktok_us(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """SFCC US TikTok Shop marketplace inventory loaded into Snowflake."""

    inventory_loader.load_region_inventory(
        context,
        s3_resource,
        snowflake,
        _build_spec(
            _constants.TIKTOK_US_FILE_NAME, _constants.TIKTOK_US_TABLE_NAME
        ),
    )


def _build_spec(
    file_name: str, table_name: str
) -> inventory_loader.RegionLoadSpec:
    return inventory_loader.RegionLoadSpec(
        bucket_env_var=_constants.AWS_BUCKET_ENV,
        s3_prefix=_constants.S3_PREFIX,
        file_name=file_name,
        schema_name=_constants.SCHEMA_NAME,
        table_name=table_name,
        add_loaded_at=True,
    )
