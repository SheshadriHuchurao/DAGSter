"""New Horizon monthly ingestion orchestration helpers."""

import logging
import pathlib
from dataclasses import dataclass
from typing import Any

import pandas as pd
import snowflake.connector

from sharkninja.common import snowflake as common_snowflake
from sharkninja.common import utils as common_utils
from sharkninja.migrated_new_horizon_monthly import constants
from sharkninja.migrated_new_horizon_monthly import utils as monthly_utils
from sharkninja.migrated_new_horizon_monthly.checkpoint import (
    ensure_checkpoint_table,
    is_file_processed,
    mark_file_processed,
)
from sharkninja.migrated_new_horizon_monthly.query_utils import (
    append_from_temp_table,
    copy_into_temp_table,
    create_file_format,
    create_stage,
    create_table,
    create_temp_table,
    truncate_table,
)
from sharkninja.migrated_new_horizon_monthly.utils import (
    _get_file_headers_from_s3,
    _get_settings,
    _get_snowflake_config,
    _log_sql,
    _NewHorizonMonthlyLoadSettings,
    _query_to_dataframe,
    _snowflake_file_format,
    _snowflake_stage,
    _upload_to_dagster_s3,
)

_INGEST_METADATA_COLUMNS = {
    "SFTP_POSTED_DATE",
    "INGEST_TIMESTAMP",
    "INGEST_JOB",
}
read_sftp_csv_dataframe = monthly_utils.read_sftp_csv_dataframe
get_sftp_file_posted_timestamp = monthly_utils.get_sftp_file_posted_timestamp
normalize_dataframe_columns = monthly_utils.normalize_dataframe_columns
build_output_name = monthly_utils.build_output_name
add_asset_output_metadata = monthly_utils.add_asset_output_metadata
_quote_snowflake_identifier = common_utils.quote_snowflake_identifier
_escape_sql_literal = common_utils.escape_sql_literal


class _NewHorizonMonthlySnowflakeClient(common_snowflake.BaseClient):
    """Monthly Snowflake helper that reuses common SQL execution helpers."""

    def __init__(
        self,
        logger: logging.Logger,
        connection: snowflake.connector.connection.SnowflakeConnection,
        settings: _NewHorizonMonthlyLoadSettings,
    ) -> None:
        super().__init__(logger, connection)
        self._settings = settings

    @property
    def _schema_name(self) -> str:
        """Returns schema name used for this monthly load."""
        return self._settings["snowflake_schema"]

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        """Returns SQL directory for monthly domain-specific scripts."""
        return pathlib.Path(__file__).parent / "sql"

    def ensure_stage_exists(self) -> None:
        """Creates the monthly S3 stage if it does not exist."""
        query = create_stage(
            stage_name=self._snowflake_stage,
            bucket=self._settings["s3_bucket_name"],
            directory=constants.S3_DIRECTORY,
            aws_access_key_id=self._settings["aws_access_key_id"],
            aws_secret_access_key=self._settings["aws_secret_access_key"],
        )
        _log_sql(self._logger, "CREATE STAGE", query)
        cursor = self._connection.cursor()
        try:
            cursor.execute(query)
        finally:
            cursor.close()

    def ensure_file_format_exists(self) -> None:
        """Creates the monthly CSV file format if it does not exist."""
        query = create_file_format(_snowflake_file_format(self._settings))
        _log_sql(self._logger, "CREATE FILE FORMAT", query)
        cursor = self._connection.cursor()
        try:
            cursor.execute(query)
        finally:
            cursor.close()

    @property
    def _snowflake_stage(self) -> str:
        return _snowflake_stage(self._settings)


@dataclass(frozen=True)
class _LoadContext:
    """Shared dependencies for monthly copy/load helper functions."""

    cursor: snowflake.connector.cursor.SnowflakeCursor
    settings: _NewHorizonMonthlyLoadSettings
    snowflake_config: dict[str, Any]
    logger: Any
    source_file_posted_at: str | None = None
    source_sftp_file_path: str | None = None


def _create_temp_table(
    cursor: snowflake.connector.cursor.SnowflakeCursor,
    schema: str,
    temp_table_name: str,
    target_table: str,
    logger: Any = None,
) -> None:
    """Creates and truncates temp table cloned from target table."""
    create_query = create_temp_table(schema, temp_table_name, target_table)
    truncate_query = truncate_table(schema, temp_table_name)
    if logger:
        _log_sql(logger, "CREATE TEMP TABLE", create_query)
        _log_sql(logger, "TRUNCATE TEMP TABLE", truncate_query)
    cursor.execute(create_query)
    cursor.execute(truncate_query)


def _append_from_temp_table(
    cursor: snowflake.connector.cursor.SnowflakeCursor,
    schema: str,
    temp_table: str,
    target_table: str,
    logger: Any = None,
) -> None:
    """Inserts staged rows from temp table into final table."""
    append_query = append_from_temp_table(schema, target_table, temp_table)
    if logger:
        _log_sql(logger, "APPEND FROM TEMP TABLE", append_query)
    cursor.execute(append_query)


def _get_column_list(
    table_name: str,
    schema_name: str,
    context: _LoadContext,
) -> list[str]:
    """Returns final table column names excluding ingest metadata columns."""
    database_name = _escape_sql_literal(context.settings["snowflake_database"])
    escaped_table_name = _escape_sql_literal(table_name)
    escaped_schema_name = _escape_sql_literal(schema_name)
    column_data = _query_to_dataframe(
        f"""
        SELECT COLUMN_NAME
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE table_catalog='{database_name}' AND
        table_name = '{escaped_table_name}' and
        TABLE_SCHEMA = '{escaped_schema_name}' AND
        COLUMN_NAME not in ('INGEST_TIMESTAMP', 'INGEST_JOB')
        ORDER BY ORDINAL_POSITION ASC
    """,
        context.snowflake_config,
        logger=context.logger,
    )
    return column_data["column_name"].tolist()


def _add_column(
    cursor: snowflake.connector.cursor.SnowflakeCursor,
    table_reference: tuple[str, str, str],
    column_name: str,
    logger: Any = None,
) -> None:
    """Adds one column to an existing final table."""
    database_name, schema_name, table_name = table_reference
    alter_query = f"""
        ALTER TABLE {database_name}.{schema_name}.{table_name}
        ADD COLUMN IF NOT EXISTS {_quote_snowflake_identifier(column_name)}
        VARCHAR(16777216)
    """
    if logger:
        _log_sql(logger, "ADD COLUMN", alter_query)
    cursor.execute(alter_query)


def _get_table_exists_count(
    cursor: snowflake.connector.cursor.SnowflakeCursor,
    table_name: str,
    database_name: str,
    schema_name: str,
    logger: Any = None,
) -> int:
    """Returns count of matching final table in information schema."""
    escaped_database_name = _escape_sql_literal(database_name)
    escaped_schema_name = _escape_sql_literal(schema_name)
    escaped_table_name = _escape_sql_literal(table_name)
    query = f"""
        SELECT COUNT(*)
        FROM INFORMATION_SCHEMA.TABLES
        WHERE TABLE_CATALOG = '{escaped_database_name}'
        AND TABLE_SCHEMA = '{escaped_schema_name}'
        AND TABLE_NAME = '{escaped_table_name}'
    """
    if logger:
        _log_sql(logger, "CHECK TABLE EXISTS", query)
    cursor.execute(query)
    result = cursor.fetchone()
    return result[0] if result else 0


def _ensure_table_exists_and_columns(
    context: _LoadContext,
    file_path: str,
    mapping: dict[str, str],
) -> None:
    """Creates final table when missing and adds new columns when needed."""
    snowflake_table_name = mapping["snowflake_table"]
    snowflake_database_name = mapping["snowflake_database"]
    snowflake_schema_name = mapping["snowflake_schema"]
    cursor = context.cursor

    table_exists = _get_table_exists_count(
        cursor,
        snowflake_table_name,
        snowflake_database_name,
        snowflake_schema_name,
        logger=context.logger,
    )

    headers = _get_file_headers_from_s3(
        file_path, context.settings, context.logger
    )
    data_headers = [
        header for header in headers if header not in _INGEST_METADATA_COLUMNS
    ]

    if table_exists == 0:
        columns_def = ", ".join(
            [
                f"{_quote_snowflake_identifier(header)} VARCHAR(16777216)"
                for header in data_headers
            ]
        )
        query = create_table(
            snowflake_database_name,
            snowflake_schema_name,
            snowflake_table_name,
            columns_def,
        )
        _log_sql(context.logger, "CREATE TABLE", query)
        cursor.execute(query)
        context.logger.info(
            f"Table '{snowflake_schema_name}.{snowflake_table_name}' created."
        )
        return

    columns = _get_column_list(
        snowflake_table_name,
        snowflake_schema_name,
        context,
    )
    for header in data_headers:
        if header not in columns:
            _add_column(
                cursor,
                (
                    snowflake_database_name,
                    snowflake_schema_name,
                    snowflake_table_name,
                ),
                header,
                logger=context.logger,
            )
    _add_column(
        cursor,
        (
            snowflake_database_name,
            snowflake_schema_name,
            snowflake_table_name,
        ),
        "SFTP_POSTED_DATE",
        logger=context.logger,
    )
    context.logger.info(
        f"Table '{snowflake_schema_name}.{snowflake_table_name}' already exists."
    )


def _copy_into_temp_table(
    context: _LoadContext,
    mapping: dict[str, str],
    file_path: str,
    snowflake_temp_table: str,
) -> dict[Any, Any] | tuple[Any, ...] | None:
    """Executes COPY INTO temp table and returns Snowflake response row."""
    settings = context.settings
    snowflake_database = mapping["snowflake_database"]
    snowflake_schema = mapping["snowflake_schema"]
    s3_uri_prefix = (
        f"s3://{settings['s3_bucket_name']}/{constants.S3_DIRECTORY}"
    )
    stage_path = file_path.replace(s3_uri_prefix, "")
    stage_uri = f"@{_snowflake_stage(settings)}/{stage_path}"
    copy_command = copy_into_temp_table(
        snowflake_database,
        snowflake_schema,
        snowflake_temp_table,
        stage_uri,
        _snowflake_file_format(settings),
    )
    _log_sql(context.logger, "COPY INTO TEMP TABLE", copy_command)
    context.cursor.execute(copy_command)
    return context.cursor.fetchone()


def _process_mapping_files(
    context: _LoadContext,
    mapping: dict[str, str],
    s3_folder: str,
) -> None:
    """Processes all staged files for a single mapping."""
    settings = context.settings
    cursor = context.cursor
    s3_prefix = s3_folder + mapping["s3_filename"]
    snowflake_temp_table = f"{mapping['snowflake_table']}_tmp_tbl"
    checkpoint_table_reference = (
        mapping["snowflake_database"],
        mapping["snowflake_schema"],
    )

    ensure_checkpoint_table(
        cursor, checkpoint_table_reference, logger=context.logger
    )

    list_files_query = f"LIST '@{_snowflake_stage(settings)}/{s3_prefix}'"
    _log_sql(context.logger, "LIST STAGE FILES", list_files_query)
    files = _query_to_dataframe(
        list_files_query, context.snowflake_config, logger=context.logger
    )
    if (
        context.source_file_posted_at
        and not files.empty
        and "last_modified" in files.columns
    ):
        files = files.sort_values("last_modified", ascending=False).head(1)
    context.logger.info(
        f"Found {len(files)} file(s) in stage for prefix '{s3_prefix}'"
    )
    for _, file_row in files.iterrows():
        _process_staged_file(
            context,
            mapping,
            file_row,
            snowflake_temp_table,
            checkpoint_table_reference,
        )


def _process_staged_file(
    context: _LoadContext,
    mapping: dict[str, str],
    file_row: pd.Series,
    snowflake_temp_table: str,
    checkpoint_table_reference: tuple[str, str],
) -> None:
    """Processes one staged file if it has not already been checkpointed."""
    source_job = mapping["source_job"]
    file_path = file_row["name"]
    source_sftp_file_path = context.source_sftp_file_path or ""
    file_last_modified = context.source_file_posted_at or ""
    if (
        not file_last_modified
        and "last_modified" in file_row
        and pd.notna(file_row["last_modified"])
    ):
        file_last_modified = str(file_row["last_modified"])
    file_identity = (source_job, source_sftp_file_path, file_last_modified)
    if is_file_processed(
        context.cursor,
        checkpoint_table_reference,
        file_identity,
        logger=context.logger,
    ):
        context.logger.info(
            f"Skipping already processed file for {source_job}: {file_path}"
        )
        return

    _ensure_table_exists_and_columns(context, file_path, mapping)
    _create_temp_table(
        context.cursor,
        mapping["snowflake_schema"],
        snowflake_temp_table,
        mapping["snowflake_table"],
        logger=context.logger,
    )
    result = _copy_into_temp_table(
        context,
        mapping,
        file_path,
        snowflake_temp_table,
    )
    if result and result[0] == "LOAD_FAILED":
        context.logger.info(
            f"The COPY INTO command for {source_job} : "
            f"{mapping['snowflake_table']} failed. Result: {result}"
        )
        raise RuntimeError(
            f"COPY INTO failed for job '{source_job}', "
            f"table '{mapping['snowflake_table']}'. Result: {result}"
        )

    context.logger.info(
        f"The COPY INTO command for {source_job} : "
        f"{mapping['snowflake_table']} succeeded."
    )
    _append_from_temp_table(
        context.cursor,
        mapping["snowflake_schema"],
        snowflake_temp_table,
        mapping["snowflake_table"],
        logger=context.logger,
    )
    mark_file_processed(
        context.cursor,
        checkpoint_table_reference,
        file_identity,
        logger=context.logger,
    )


def s3_csv_to_snowflake(
    s3_folder: str,
    data_mappings: list[dict],
    logger: Any,
    source_file_posted_at: str | None = None,
    source_sftp_file_path: str | None = None,
) -> None:
    """Replica of common loader, scoped for migrated monthly module."""
    if not data_mappings:
        logger.info("No mappings found for monthly load.")
        return

    settings = _get_settings()
    snowflake_config = _get_snowflake_config(settings)
    logger.info(
        f"Connecting to Snowflake: account={snowflake_config['account']}, "
        f"database={snowflake_config['database']}, "
        f"schema={snowflake_config['schema']}, "
        f"warehouse={snowflake_config['warehouse']}, "
        f"role={snowflake_config['role']}"
    )
    conn = snowflake.connector.connect(**snowflake_config)
    cursor = conn.cursor()
    shared_logger = (
        logger if isinstance(logger, logging.Logger) else logging.getLogger()
    )
    monthly_client = _NewHorizonMonthlySnowflakeClient(
        logger=shared_logger,
        connection=conn,
        settings=settings,
    )
    context = _LoadContext(
        cursor=cursor,
        settings=settings,
        snowflake_config=snowflake_config,
        logger=logger,
        source_file_posted_at=source_file_posted_at,
        source_sftp_file_path=source_sftp_file_path,
    )

    try:
        monthly_client.ensure_file_format_exists()
        logger.info(
            f"Ensured Snowflake file format exists: {_snowflake_file_format(settings)}"
        )

        monthly_client.ensure_stage_exists()
        logger.info(
            f"Ensured Snowflake stage exists: {_snowflake_stage(settings)}"
        )

        for mapping in data_mappings:
            _process_mapping_files(
                context=context,
                mapping=mapping,
                s3_folder=s3_folder,
            )
    finally:
        cursor.close()
        conn.close()


def upload_dataframe_to_s3_and_load_to_snowflake(
    df: pd.DataFrame,
    s3_folder: str,
    output_name: str,
    config_mappings: list[dict[str, Any]],
    logger: Any,
) -> None:
    """Uploads DataFrame to S3 and loads it into Snowflake."""
    logger.info(
        f"Uploading DataFrame to S3 folder '{s3_folder}' as '{output_name}'."
    )
    _upload_to_dagster_s3(df, s3_folder, output_name, logger)
    logger.info("Loading uploaded CSV from S3 into Snowflake.")
    source_file_posted_at = df.attrs.get("source_file_posted_at")
    source_sftp_file_path = df.attrs.get("source_sftp_file_path")
    s3_csv_to_snowflake(
        s3_folder,
        config_mappings,
        logger,
        source_file_posted_at=source_file_posted_at,
        source_sftp_file_path=source_sftp_file_path,
    )
