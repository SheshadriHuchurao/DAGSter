"""Shared load helpers for SFCC inventory ingestions.

The inventory tables are small, full-snapshot CSV drops, so the loader is a
schema-agnostic replace: it reads whatever columns the CSV contains and lets
``write_pandas`` create or replace the Snowflake table to match. Columns added
to or removed from the source flow through automatically without a code change.
"""

import dataclasses
import datetime as dt
import io
from typing import Final

import botocore.exceptions as botocore_exceptions
import pandas as pd
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource
from snowflake.connector.pandas_tools import write_pandas

import dagster

LOADED_AT_COLUMN: Final = "_LOADED_AT"


@dataclasses.dataclass(frozen=True)
class RegionLoadSpec:
    """Configuration describing where to read a region CSV from and load to."""

    bucket_env_var: str
    s3_prefix: str
    file_name: str
    schema_name: str
    table_name: str
    add_loaded_at: bool = False


def load_region_inventory(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
    spec: RegionLoadSpec,
) -> None:
    """Downloads a region inventory CSV from S3 and reloads it in Snowflake."""

    bucket_name = _require_bucket_name(context, spec.bucket_env_var)
    object_key = f"{spec.s3_prefix}/{spec.file_name}"
    dataframe = _read_inventory_dataframe(
        context, s3_resource, bucket_name, object_key, spec.add_loaded_at
    )
    _replace_table(context, snowflake, dataframe, spec)


def _require_bucket_name(
    context: dagster.AssetExecutionContext, bucket_env_var: str
) -> str:
    bucket_name = dagster.EnvVar(bucket_env_var).get_value()
    if bucket_name is None:
        message = f"Environment variable '{bucket_env_var}' is not set"
        context.log.error(message)
        raise ValueError(message)
    return bucket_name


def _read_inventory_dataframe(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    bucket_name: str,
    object_key: str,
    add_loaded_at: bool,
) -> pd.DataFrame:
    context.log.info(
        "Downloading inventory from s3://%s/%s", bucket_name, object_key
    )
    raw_bytes = _fetch_s3_bytes(context, s3_resource, bucket_name, object_key)
    dataframe = pd.read_csv(
        io.BytesIO(raw_bytes), dtype=str, keep_default_na=False
    )
    dataframe.columns = [
        _normalize_column_name(column) for column in dataframe.columns
    ]
    context.log.info(
        "Parsed %s row(s) and %s column(s): %s",
        len(dataframe),
        len(dataframe.columns),
        ", ".join(dataframe.columns),
    )
    if add_loaded_at:
        dataframe[LOADED_AT_COLUMN] = dt.datetime.now(dt.timezone.utc)
        context.log.info("Added audit column %s", LOADED_AT_COLUMN)
    return dataframe


def _replace_table(
    context: dagster.AssetExecutionContext,
    snowflake: SnowflakeResource,
    dataframe: pd.DataFrame,
    spec: RegionLoadSpec,
) -> None:
    context.log.info(
        "Replacing %s.%s with %s row(s)",
        spec.schema_name,
        spec.table_name,
        len(dataframe),
    )
    with snowflake.get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(f'CREATE SCHEMA IF NOT EXISTS "{spec.schema_name}"')
        context.log.info("Ensured schema %s exists", spec.schema_name)
        success, chunk_count, inserted_rows, _ = write_pandas(
            conn=connection,
            df=dataframe,
            table_name=spec.table_name,
            schema=spec.schema_name,
            quote_identifiers=False,
            auto_create_table=True,
            overwrite=True,
        )
        if not success:
            message = (
                f"write_pandas failed when loading "
                f"{spec.schema_name}.{spec.table_name}"
            )
            context.log.error(message)
            raise RuntimeError(message)
        if spec.add_loaded_at:
            with connection.cursor() as cursor:
                cursor.execute(_build_enforce_loaded_at_statement(spec))
            context.log.info(
                "Enforced NOT NULL on %s.%s.%s",
                spec.schema_name,
                spec.table_name,
                LOADED_AT_COLUMN,
            )
    context.log.info(
        "Inserted %s rows across %s chunk(s) into %s.%s",
        inserted_rows,
        chunk_count,
        spec.schema_name,
        spec.table_name,
    )


def _build_enforce_loaded_at_statement(spec: RegionLoadSpec) -> str:
    """``ALTER`` promoting the audit column to ``NOT NULL`` after the reload.

    ``write_pandas`` recreates the table with a nullable ``_LOADED_AT``; the
    reload populates every row, so the column is promoted to the ``NOT NULL``
    state the repo audit-column rule requires.
    """
    return (
        f'ALTER TABLE "{spec.schema_name}"."{spec.table_name}" '
        f'MODIFY COLUMN "{LOADED_AT_COLUMN}" SET NOT NULL'
    )


def _fetch_s3_bytes(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    bucket_name: str,
    object_key: str,
) -> bytes:
    try:
        response = s3_resource.get_client().get_object(
            Bucket=bucket_name, Key=object_key
        )
    except botocore_exceptions.ClientError as error:
        error_code = error.response.get("Error", {}).get("Code")
        if error_code == "NoSuchKey":
            message = f"S3 object not found: s3://{bucket_name}/{object_key}"
            context.log.error(message)
            raise FileNotFoundError(message) from error
        raise
    return response["Body"].read()


def _normalize_column_name(name: str) -> str:
    """Snowflake-friendly upper-case identifier for a raw CSV header."""
    return name.upper().replace("-", "_")
