"""SQL query builders for migrated New Horizon monthly Snowflake loads."""

from sharkninja.common import utils as common_utils


def append_from_temp_table(
    schema: str, target_table: str, temp_table: str
) -> str:
    """Returns SQL to append staged rows from temp table to final table."""
    return f"""
        INSERT INTO {schema}.{target_table}
        SELECT * FROM {schema}.{temp_table}
    """


def copy_into_temp_table(
    database_name: str,
    schema_name: str,
    temp_table_name: str,
    stage_uri: str,
    file_format_name: str,
) -> str:
    """Returns SQL to copy staged file rows into temporary table."""
    escaped_file_format_name = common_utils.escape_sql_literal(
        file_format_name
    )

    return f"""
        COPY INTO {database_name}.{schema_name}.{temp_table_name}
        FROM '{stage_uri}'
        FILE_FORMAT = (FORMAT_NAME = '{escaped_file_format_name}')
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        PURGE = FALSE;
    """


def create_checkpoint_table(
    database_name: str,
    schema_name: str,
    checkpoint_table_name: str,
) -> str:
    """Returns SQL to create checkpoint table if it does not exist."""
    # SOURCE_JOB: monthly asset/source identifier.
    # SFTP_FILE_PATH: absolute source path on SFTP.
    # SFTP_POSTED_DATE: SFTP posted/last-modified timestamp used in checkpoint checks.
    # PROCESSED_AT: timestamp when checkpoint row is inserted.
    return f"""
        CREATE TABLE IF NOT EXISTS
        {database_name}.{schema_name}.{checkpoint_table_name}
        (
            SOURCE_JOB VARCHAR(16777216),
            SFTP_FILE_PATH VARCHAR(16777216),
            SFTP_POSTED_DATE VARCHAR(16777216),
            PROCESSED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
        )
    """


def create_file_format(file_format_name: str) -> str:
    """Returns SQL to create the CSV file format used by monthly loads."""
    # Keep this file format aligned with monthly COPY INTO expectations.
    return f"""
        CREATE OR REPLACE FILE FORMAT {file_format_name}
        TYPE = CSV
        FIELD_DELIMITER = ','
        FIELD_OPTIONALLY_ENCLOSED_BY = '"'
        PARSE_HEADER = TRUE
        ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
        SKIP_BLANK_LINES = TRUE
        NULL_IF = ('NULL', 'null', '');
    """


def create_stage(
    stage_name: str,
    bucket: str,
    directory: str,
    aws_access_key_id: str,
    aws_secret_access_key: str,
) -> str:
    """Returns SQL to create the monthly S3-backed Snowflake stage."""
    return f"""
        CREATE STAGE IF NOT EXISTS {stage_name}
        URL = 's3://{bucket}/{directory.rstrip("/")}/'
        CREDENTIALS = (
            AWS_KEY_ID = '{aws_access_key_id}'
            AWS_SECRET_KEY = '{aws_secret_access_key}'
        )
    """


def create_table(
    database_name: str,
    schema_name: str,
    table_name: str,
    columns_def: str,
) -> str:
    """Returns SQL to create final table with ingest metadata columns."""
    columns_sql = ""
    if columns_def.strip():
        columns_sql = f"{columns_def},"
    return f"""
        CREATE TABLE IF NOT EXISTS
        {database_name}.{schema_name}.{table_name}
        (
            {columns_sql}
            SFTP_POSTED_DATE VARCHAR(16777216),
            INGEST_TIMESTAMP TIMESTAMP_NTZ,
            INGEST_JOB VARCHAR(16777216)
        )
        ROW_TIMESTAMP = TRUE;
    """


def create_temp_table(
    schema: str, temp_table_name: str, target_table: str
) -> str:
    """Returns SQL to clone target table into a temporary table."""
    return (
        f"CREATE OR REPLACE TEMPORARY TABLE {schema}.{temp_table_name} "
        f"CLONE {schema}.{target_table}"
    )


def get_processed_file_count(
    table_reference: tuple[str, str],
    checkpoint_table_name: str,
    file_identity: tuple[str, str, str],
) -> str:
    """Returns SQL to count processed rows at or after the current SFTP post time."""
    database_name, schema_name = table_reference
    source_job, sftp_file_path, sftp_posted_date = file_identity

    return f"""
        SELECT COUNT(*)
        FROM {database_name}.{schema_name}.{checkpoint_table_name}
        WHERE SOURCE_JOB = '{common_utils.escape_sql_literal(source_job)}'
        AND SFTP_FILE_PATH = '{common_utils.escape_sql_literal(sftp_file_path)}'
        AND TO_TIMESTAMP_NTZ(SFTP_POSTED_DATE) >= TO_TIMESTAMP_NTZ(
            '{common_utils.escape_sql_literal(sftp_posted_date)}'
        )
    """


def insert_processed_file(
    table_reference: tuple[str, str],
    checkpoint_table_name: str,
    file_identity: tuple[str, str, str],
) -> str:
    """Returns SQL to insert a processed-file checkpoint row."""
    database_name, schema_name = table_reference
    source_job, sftp_file_path, sftp_posted_date = file_identity

    return f"""
        INSERT INTO {database_name}.{schema_name}.{checkpoint_table_name}
        (
            SOURCE_JOB,
            SFTP_FILE_PATH,
            SFTP_POSTED_DATE,
            PROCESSED_AT
        )
        VALUES (
            '{common_utils.escape_sql_literal(source_job)}',
            '{common_utils.escape_sql_literal(sftp_file_path)}',
            '{common_utils.escape_sql_literal(sftp_posted_date)}',
            CURRENT_TIMESTAMP()
        )
    """


def truncate_table(schema: str, table_name: str) -> str:
    """Returns SQL to truncate a table."""
    return f"TRUNCATE TABLE {schema}.{table_name}"
