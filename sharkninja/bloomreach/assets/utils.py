"""Utility functions for the Bloomreach project."""

from dataclasses import dataclass

from dagster_aws import s3
from snowflake.connector.errors import Error as SnowflakeError

from dagster import AssetExecutionContext

from .. import _snowflake


@dataclass
class StageConfig:
    """Configuration for creating a Snowflake stage."""

    bucket: str
    path: str


def create_snowflake_table(
    context: AssetExecutionContext,
    conn,
    table_name: str,
) -> None:
    """Create or replace a table in Snowflake using a SQL script."""
    client = _snowflake.Client(context.log, conn)
    try:
        client.create_and_set_schema()
        client.create_table(table_name)
        context.log.info("Table '%s' created successfully.", table_name)
    except SnowflakeError as exc:
        context.log.error("Error creating table in Snowflake: %s", exc)
        raise


def create_snowflake_stage(
    context: AssetExecutionContext,
    snowflake_connection,
    s3_resource: s3.S3Resource,
    stage_name: str,
    config: StageConfig,
) -> str:
    """Create a Snowflake stage pointing at the provided S3 path."""
    client = _snowflake.Client(context.log, snowflake_connection)
    client.create_stage_custom(
        s3_resource,
        stage_name,
        config.bucket,
        config.path,
    )
    return stage_name


def copy_into_table(
    context: AssetExecutionContext,
    snowflake_connection,
    table_name: str,
    stage_name: str,
) -> None:
    """Copy data from a Snowflake stage into a table."""
    client = _snowflake.Client(context.log, snowflake_connection)
    client.copy_into_table(table_name, stage_name)
