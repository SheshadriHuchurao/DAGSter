"""Utility helpers for migrated New Horizon monthly ingestion."""

import csv
import datetime
import os
from io import StringIO
from typing import Any
from urllib.parse import urlparse

import boto3
import pandas as pd
import snowflake.connector

from sharkninja.common import alternative_snowflake, new_horizon_utils
from sharkninja.common.utils import redact_aws_credentials
from sharkninja.migrated_new_horizon_monthly import constants

_NewHorizonMonthlyLoadSettings = dict[str, str]


def _log_sql(logger: Any, label: str, sql: str) -> None:
    """Logs a SQL query with a descriptive label for manual execution."""
    logger.info(f"[SQL] {label}:\n{redact_aws_credentials(sql)}")


def _snowflake_stage(settings: _NewHorizonMonthlyLoadSettings) -> str:
    """Returns fully-qualified Snowflake stage name."""
    return (
        f"{settings['snowflake_database']}."
        f"{settings['snowflake_schema']}."
        "S3_NH_STAGE"
    )


def _snowflake_file_format(
    settings: _NewHorizonMonthlyLoadSettings,
) -> str:
    """Returns fully-qualified Snowflake file format name."""
    return (
        f"{settings['snowflake_database']}."
        f"{settings['snowflake_schema']}."
        "CSV_FORMAT_PARSE_HEADER"
    )


def _required_env(name: str) -> str:
    """Returns required environment variable value."""
    value = os.getenv(name)
    if not value:
        raise ValueError(f"{name} is required")
    return value


def _optional_env(name: str, default: str = "") -> str:
    """Returns optional environment variable value."""
    return os.getenv(name, default)


def _get_settings() -> _NewHorizonMonthlyLoadSettings:
    """Reads monthly runtime settings from environment variables."""
    return {
        "aws_access_key_id": _required_env("DAGSTER_AWS_ACCESS_KEY_ID"),
        "aws_secret_access_key": _required_env(
            "DAGSTER_AWS_SECRET_ACCESS_KEY"
        ),
        "aws_region": _optional_env("AWS_DEFAULT_REGION", "us-east-1"),
        "s3_bucket_name": _required_env("DAGSTER_AWS_BUCKET"),
        "snowflake_database": _required_env("SNOWFLAKE_DATABASE"),
        "snowflake_schema": constants.SNOWFLAKE_SCHEMA,
        "snowflake_user": _required_env("SNOWFLAKE_USER"),
        "snowflake_account": _required_env("SNOWFLAKE_ACCOUNT"),
        "snowflake_warehouse": _required_env("SNOWFLAKE_WAREHOUSE"),
        "snowflake_role": _required_env("DAGSTER_SNOWFLAKE_ROLE"),
    }


def _get_snowflake_config(
    settings: _NewHorizonMonthlyLoadSettings,
) -> dict[str, Any]:
    """Builds Snowflake connector config."""
    authentication = alternative_snowflake.get_authentication_arguments()
    return {
        "user": settings["snowflake_user"],
        "account": settings["snowflake_account"],
        "warehouse": settings["snowflake_warehouse"],
        "database": settings["snowflake_database"],
        "schema": settings["snowflake_schema"],
        "role": settings["snowflake_role"],
        **authentication,
    }


def _query_to_dataframe(
    query: str,
    snowflake_config: dict[str, Any],
    logger: Any = None,
) -> pd.DataFrame:
    """Runs a query and returns a DataFrame."""
    if logger:
        _log_sql(logger, "QUERY", query)
    tmp_conn = snowflake.connector.connect(**snowflake_config)
    try:
        tmp_cursor = tmp_conn.cursor()
        try:
            tmp_cursor.execute(query)
            columns = [col[0].lower() for col in tmp_cursor.description]
            rows = tmp_cursor.fetchall()
            return pd.DataFrame(rows, columns=columns)
        finally:
            tmp_cursor.close()
    finally:
        tmp_conn.close()


def _resolve_s3_file_location(
    file_path: str, settings: _NewHorizonMonthlyLoadSettings
) -> tuple[str, str]:
    """Resolves S3 bucket and key from LIST output path."""
    parsed_uri = urlparse(file_path)
    if parsed_uri.scheme == "s3" and parsed_uri.netloc:
        return parsed_uri.netloc, parsed_uri.path.lstrip("/")
    s3_uri_prefix = (
        f"s3://{settings['s3_bucket_name']}/{constants.S3_DIRECTORY}"
    )
    return settings["s3_bucket_name"], file_path.replace(s3_uri_prefix, "")


def _get_file_headers_from_s3(
    file_path: str,
    settings: _NewHorizonMonthlyLoadSettings,
    logger: Any,
) -> list[str]:
    """Reads CSV header row from S3 file."""
    s3_client = boto3.client(
        "s3",
        aws_access_key_id=settings["aws_access_key_id"],
        aws_secret_access_key=settings["aws_secret_access_key"],
        region_name=settings["aws_region"],
    )
    s3_bucket, s3_key = _resolve_s3_file_location(file_path, settings)
    logger.info(
        f"Fetching S3 object for schema inference: "
        f"bucket={s3_bucket}, key={s3_key}"
    )
    file_obj = s3_client.get_object(Bucket=s3_bucket, Key=s3_key)
    file_content = file_obj["Body"].read().decode("utf-8")
    return next(csv.reader(StringIO(file_content)))


def read_sftp_csv_dataframe(file_path: str, logger: Any) -> pd.DataFrame:
    """Reads CSV content from New Horizons SFTP into a DataFrame."""
    logger.info("Creating SFTP connection.")
    sftp, transport = new_horizon_utils.create_new_horizons_sftp_connection()
    try:
        logger.info(f"Reading SFTP file: {file_path}")
        file_content = new_horizon_utils.read_sftp_file_content(
            sftp, transport, file_path
        )
        df = pd.read_csv(StringIO(file_content))
        logger.info(
            f"Loaded DataFrame from SFTP file with {len(df.index)} rows and "
            f"{len(df.columns)} columns."
        )
        return df
    finally:
        sftp.close()
        transport.close()


def get_sftp_file_posted_timestamp(file_path: str, logger: Any) -> str:
    """Returns UTC posted timestamp for an SFTP file."""
    logger.info(f"Fetching SFTP posted timestamp for file: {file_path}")
    sftp, transport = new_horizon_utils.create_new_horizons_sftp_connection()
    try:
        modified_epoch = sftp.stat(file_path).st_mtime
        if modified_epoch is None:
            raise ValueError(
                f"SFTP file posted timestamp not available for {file_path}"
            )
        posted_timestamp = datetime.datetime.fromtimestamp(
            modified_epoch, tz=datetime.timezone.utc
        ).strftime("%Y-%m-%d %H:%M:%S")
        logger.info(
            f"Resolved SFTP posted timestamp for {file_path}: {posted_timestamp}"
        )
        return posted_timestamp
    finally:
        sftp.close()
        transport.close()


def normalize_dataframe_columns(
    df: pd.DataFrame, logger: Any, prefix_numeric_columns: bool = False
) -> pd.DataFrame:
    """Normalizes column names and optionally prefixes numeric headers."""
    df.columns = df.columns.str.upper().str.replace(" ", "_")
    if prefix_numeric_columns:
        df.columns = df.columns.map(
            lambda column: (
                "_" + column if column and column[0].isdigit() else column
            )
        )
    logger.info("Normalized DataFrame column names.")
    return df


def build_output_name(file_prefix: str, logger: Any) -> str:
    """Builds timestamped output file name for S3 upload."""
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    output_name = f"{file_prefix}_{timestamp}.csv"
    logger.info(f"Generated output filename: {output_name}")
    return output_name


def _upload_to_dagster_s3(
    df: pd.DataFrame,
    s3_folder: str,
    output_name: str,
    logger: Any,
) -> None:
    """Uploads DataFrame CSV to the Dagster S3 bucket used by the Snowflake stage."""
    settings = _get_settings()
    upload_df = df.copy()
    source_file_posted_at = str(df.attrs.get("source_file_posted_at", ""))
    upload_df["SFTP_POSTED_DATE"] = source_file_posted_at
    upload_df["INGEST_TIMESTAMP"] = datetime.datetime.now()
    upload_df["INGEST_JOB"] = "Dagster"
    upload_df.columns = upload_df.columns.str.upper().str.replace(" ", "_")

    s3_key = constants.S3_DIRECTORY + s3_folder + output_name
    logger.info(
        f"Uploading to Dagster S3: bucket={settings['s3_bucket_name']}, "
        f"key={s3_key}"
    )

    csv_buffer = StringIO()
    upload_df.to_csv(csv_buffer, index=False, quoting=csv.QUOTE_NONNUMERIC)

    session = boto3.Session(
        aws_access_key_id=settings["aws_access_key_id"],
        aws_secret_access_key=settings["aws_secret_access_key"],
    )
    s3_resource = session.resource("s3")
    s3_resource.Bucket(settings["s3_bucket_name"]).put_object(
        Key=s3_key, Body=csv_buffer.getvalue()
    )
    logger.info(
        f"DataFrame uploaded to s3://{settings['s3_bucket_name']}/{s3_key}"
    )


def add_asset_output_metadata(
    context: Any,
    df: pd.DataFrame,
    config_mappings: list[dict[str, Any]],
) -> None:
    """Adds standard output metadata for migrated monthly ingestion assets."""
    table_name = (
        config_mappings[0]["snowflake_table"] if config_mappings else ""
    )
    schema_name = (
        config_mappings[0]["snowflake_schema"] if config_mappings else ""
    )
    database_name = (
        config_mappings[0]["snowflake_database"] if config_mappings else ""
    )
    context.add_output_metadata(
        {
            "database_name": database_name,
            "schema": schema_name,
            "table_name": table_name,
            "total_records": len(df.index),
        }
    )
