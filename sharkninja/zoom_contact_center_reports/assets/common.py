"""Shared helpers for Zoom Contact Center assets."""

import os
from typing import Protocol

import dagster as dg
from sharkninja.common import constants as common_constants
from sharkninja.common import env_id, utils
from sharkninja.zoom_contact_center_reports.constants import (
    START_DATE,
    ZOOM_CONTACT_CENTER_V2_SCHEMA,
    ZOOM_FILE_FORMAT_NAME,
)

_PARTITIONS = dg.DailyPartitionsDefinition(
    start_date=START_DATE, timezone="UTC"
)
BUCKET = common_constants.NEW_AWS_BUCKET
_DEFAULT_FILE_FORMAT = {
    "type": "CSV",
    "field_delimiter": ",",
    "skip_header": 1,
    "empty_field_as_null": True,
}
DATABASE = os.getenv("SNOWFLAKE_DATABASE", "DATA_LAKE_TEST")
SCHEMA = ZOOM_CONTACT_CENTER_V2_SCHEMA
AWS_KEY_ID = dg.EnvVar("DAGSTER_AWS_ACCESS_KEY_ID").get_value()
AWS_SECRET_KEY = dg.EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY").get_value()


def create_file_format(file_format_cfg: dict) -> str:
    """Helper to generate file format sql"""
    create_file_format_sql = (
        f"CREATE OR REPLACE FILE FORMAT {DATABASE}.{SCHEMA}.{ZOOM_FILE_FORMAT_NAME} "
        f"TYPE = {file_format_cfg['type']} "
        f"FIELD_DELIMITER = '{file_format_cfg['field_delimiter']}' "
        f"SKIP_HEADER = {file_format_cfg['skip_header']} "
        f"EMPTY_FIELD_AS_NULL = "
        f"{'TRUE' if file_format_cfg['empty_field_as_null'] else 'FALSE'} "
        "FIELD_OPTIONALLY_ENCLOSED_BY = '\"' "
        "ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE"
    )

    return create_file_format_sql


def create_stage(prefix: str, stage_name: str) -> str:
    """Helper to generate stage SQL"""
    create_stage_sql = (
        f"CREATE OR REPLACE STAGE {DATABASE}.{SCHEMA}.{stage_name} "
        f"URL='s3://{BUCKET}/{prefix}' "
        f"CREDENTIALS=(AWS_KEY_ID='{AWS_KEY_ID}' "
        f"AWS_SECRET_KEY='{AWS_SECRET_KEY}')"
    )

    return create_stage_sql


def create_schema(database: str, scheme: str) -> str:
    """Helper to generate schema SQL"""

    return f"CREATE SCHEMA IF NOT EXISTS {database}.{scheme}"


def ddl_column_sql(columns_dict: dict[str, str]) -> str:
    """Build comma-separated column definitions for CREATE TABLE."""
    return ", ".join(
        f"{column} {definition}" for column, definition in columns_dict.items()
    )


def _historic_prefix(list_key: str) -> str:
    return (
        f"{env_id.path}/dagster-io/zoom_historic_{list_key}_dataset"
    ).rstrip("/")


def _build_columns(field_names: dict[str, str]) -> list[str]:
    columns = list(field_names)
    if "ingested_at" in columns:
        columns.remove("ingested_at")
    if "source_file_name" not in columns:
        columns.append("source_file_name")
    return columns


def _build_columns_dict(
    columns: list[str],
    field_names: dict[str, str],
    default_ingested_at: str,
) -> dict[str, str]:
    columns_dict = {
        column: field_names.get(column, "VARCHAR") for column in columns
    }
    if "source_file_name" not in columns_dict:
        columns_dict["source_file_name"] = field_names.get(
            "source_file_name", "VARCHAR"
        )
    if "ingested_at" not in columns_dict:
        columns_dict["ingested_at"] = field_names.get(
            "ingested_at", default_ingested_at
        )
    return columns_dict


def _build_copy_sql(
    table: str,
    stage_name: str,
    columns: list[str],
    columns_dict: dict[str, str],
    partition_pattern: str,
) -> str:
    columns_list = ", ".join(columns)
    select_casts = []
    for idx, column in enumerate(columns, start=1):
        column_type = columns_dict[column].split()[0]
        if column_type == "VARIANT":
            select_casts.append(f"TRY_PARSE_JSON(${idx})")
        else:
            select_casts.append(f"${idx}::{column_type}")

    select_sql = ",\n            ".join(select_casts)
    return f"""
    COPY INTO {DATABASE}.{SCHEMA}.{table} ({columns_list})
    FROM (
        SELECT
            {select_sql}
        FROM @{DATABASE}.{SCHEMA}.{stage_name}
    )
    FILE_FORMAT = {DATABASE}.{SCHEMA}.{ZOOM_FILE_FORMAT_NAME}
    PATTERN='{partition_pattern}'
    ON_ERROR = CONTINUE
    """


class _SnowflakeCursor(Protocol):
    """Protocol for a Snowflake cursor."""

    def execute(self, sql: str) -> None:
        """Execute a SQL statement."""
        raise NotImplementedError

    def fetchall(self) -> list[tuple[object, ...]]:
        """Return all rows from the last query."""
        raise NotImplementedError

    def __enter__(self) -> "_SnowflakeCursor":
        """Enter the cursor context."""
        raise NotImplementedError

    def __exit__(
        self,
        exc_type: type | None,
        exc: BaseException | None,
        tb: object | None,
    ) -> bool:
        """Exit the cursor context."""
        raise NotImplementedError


class _SnowflakeConnection(Protocol):
    """Protocol for a Snowflake connection."""

    def cursor(self) -> _SnowflakeCursor:
        """Return a cursor for the connection."""
        raise NotImplementedError

    def __enter__(self) -> "_SnowflakeConnection":
        """Enter the connection context."""
        raise NotImplementedError

    def __exit__(
        self,
        exc_type: type | None,
        exc: BaseException | None,
        tb: object | None,
    ) -> bool:
        """Exit the connection context."""
        raise NotImplementedError


class _SnowflakeResource(Protocol):
    """Protocol for a Snowflake resource."""

    def get_connection(self) -> _SnowflakeConnection:
        """Return a connection context manager."""
        raise NotImplementedError


# pylint: disable=too-many-arguments,too-many-positional-arguments
def _execute_copy(
    context: dg.AssetExecutionContext,
    sf: _SnowflakeResource,
    create_schema_sql: str,
    create_file_format_sql: str,
    create_stage_sql: str,
    stage_name: str,
    create_table: str,
    copy_sql: str,
    redact_stage_sql: bool,
) -> None:
    with sf.get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(create_schema_sql)
            context.log.info(f"Executed: {create_schema_sql}")

            cur.execute(create_file_format_sql)
            context.log.info(f"Executed: {create_file_format_sql}")

            cur.execute(create_stage_sql)
            stage_log = create_stage_sql
            if redact_stage_sql:
                stage_log = utils.redact_aws_credentials(create_stage_sql)
            context.log.info(f"Executed: {stage_log}")

            list_files_sql = f"LIST @{DATABASE}.{SCHEMA}.{stage_name}"
            cur.execute(list_files_sql)
            files_in_stage = cur.fetchall()
            context.log.info(
                f"Files in stage (showing first 10): {files_in_stage[:10]}"
            )
            context.log.info(f"Total files in stage: {len(files_in_stage)}")

            cur.execute(create_table)
            context.log.info(f"Executed: {create_table}")

            cur.execute(copy_sql)
            context.log.info("COPY INTO executed successfully")


# pylint: disable=too-many-locals
def _load_partition_to_snowflake(
    context: dg.AssetExecutionContext,
    sf: _SnowflakeResource,
    *,
    table: str,
    prefix: str,
    columns: list[str],
    columns_dict: dict[str, str],
    partition_pattern: str,
    redact_stage_sql: bool,
) -> None:
    """Create/load a Snowflake table from staged CSVs for one partition."""
    stage_name = f"STAGE_{table}_S3"
    create_table = (
        "CREATE TABLE IF NOT EXISTS "
        f"{DATABASE}.{SCHEMA}.{table}({ddl_column_sql(columns_dict)});"
    )

    context.log.info(
        f"Using PATTERN: {partition_pattern} for partition {context.partition_key}"
    )
    copy_sql = _build_copy_sql(
        table=table,
        stage_name=stage_name,
        columns=columns,
        columns_dict=columns_dict,
        partition_pattern=partition_pattern,
    )
    _execute_copy(
        context,
        sf,
        create_schema(DATABASE, SCHEMA),
        create_file_format(_DEFAULT_FILE_FORMAT.copy()),
        create_stage(prefix, stage_name),
        stage_name,
        create_table,
        copy_sql,
        redact_stage_sql=redact_stage_sql,
    )

    context.log.info(
        f"Loaded data into {DATABASE}.{SCHEMA}.{table} "
        f"from s3://{BUCKET}/{prefix}"
    )
