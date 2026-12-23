"""Assets that orchestrate the Horizon Media ingestion pipeline."""

from dataclasses import dataclass
from datetime import datetime, timezone
from io import BytesIO
from tempfile import NamedTemporaryFile
from typing import Iterable

import pandas as pd
from botocore.exceptions import ClientError
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource
from snowflake.connector.pandas_tools import write_pandas

import dagster
from dagster import AssetIn, AssetKey, EnvVar, MetadataValue, asset
from sharkninja.common import constants

from .. import _constants

_SOURCE_BUCKET_ENV = "HORIZON_AWS_BUCKET"
_DESTINATION_BUCKET_ENV = "AWS_S3_BUCKET_NAME"


@dataclass(frozen=True)
class CopiedFileInfo:
    """Describes the Horizon Media file copied into the SharkNinja bucket."""

    bucket: str
    key: str


def _build_create_table_sql(columns: list[str]) -> str:
    """Builds a CREATE TABLE statement dynamically from the given column names.

    Column names are double-quoted to safely handle reserved words and
    prevent SQL injection from untrusted CSV headers.
    """

    column_lines = ",\n    ".join(
        f'"{column_name}" VARCHAR(16777216)' for column_name in columns
    )
    return (
        f"CREATE TABLE IF NOT EXISTS {_constants.TABLE_NAME} (\n"
        f"    {column_lines}\n"
        ")"
    )


def _require_env_var(context: dagster.AssetExecutionContext, name: str) -> str:
    """Return an environment variable value or raise a descriptive error."""

    value = EnvVar(name).get_value()
    if value is None:
        message = f"Environment variable '{name}' is not set"
        context.log.error(message)
        raise ValueError(message)
    return value


def _download_to_buffer(
    s3_resource: s3.S3Resource, bucket_name: str, object_key: str
) -> BytesIO:
    """Download an S3 object into an in-memory buffer."""

    buffer = BytesIO()
    s3_resource.get_client().download_fileobj(bucket_name, object_key, buffer)
    buffer.seek(0)
    return buffer


def _read_horizon_dataframe(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    bucket_name: str,
    object_key: str,
) -> pd.DataFrame:
    """Download the Horizon Media CSV from S3 and return it as a DataFrame."""

    context.log.info(
        "Downloading copied Horizon Media file from s3://%s/%s",
        bucket_name,
        object_key,
    )
    buffer = _download_to_buffer(s3_resource, bucket_name, object_key)

    context.log.info("Reading CSV into pandas DataFrame")
    dataframe = pd.read_csv(
        buffer,
        dtype=str,
        keep_default_na=False,
        na_values=[],
        escapechar="\\",
    )
    dataframe.columns = [column.upper() for column in dataframe.columns]
    return dataframe.replace({"": None, "\\N": None})


def _ensure_horizon_file_exists(
    context: dagster.AssetExecutionContext,
    resource: s3.S3Resource,
    bucket_name: str,
    object_key: str,
) -> None:
    """Verify the Horizon Media file exists before copying it."""

    try:
        resource.get_client().head_object(Bucket=bucket_name, Key=object_key)
    except ClientError as error:
        error_code = error.response.get("Error", {}).get("Code")
        status_code = error.response.get("ResponseMetadata", {}).get(
            "HTTPStatusCode"
        )
        # S3 returns 403 (rather than 404) on HeadObject when the caller
        # lacks s3:ListBucket and the object does not exist. Treat both
        # as "file not yet uploaded" so the run surfaces a clear
        # FileNotFoundError instead of a generic ClientError.
        if error_code in ("404", "NoSuchKey", "403", "Forbidden") or (
            status_code in (403, 404)
        ):
            message = (
                "Required Horizon Media file "
                f"'s3://{bucket_name}/{object_key}' was not found"
            )
            context.log.error(message)
            raise FileNotFoundError(message) from error
        raise


def _copy_between_buckets(
    context: dagster.AssetExecutionContext,
    source_resource: s3.S3Resource,
    destination_resource: s3.S3Resource,
    source_bucket: str,
    destination: CopiedFileInfo,
) -> None:
    """Copy the Horizon Media file via a temporary file into the managed bucket."""

    destination_bucket = destination.bucket
    object_key = destination.key
    horizon_object = f"s3://{source_bucket}/{object_key}"
    destination_object = f"s3://{destination_bucket}/{object_key}"
    with NamedTemporaryFile() as temp_file:
        context.log.info(
            "Downloading %s to temporary file %s",
            horizon_object,
            temp_file.name,
        )
        try:
            source_resource.get_client().download_fileobj(
                source_bucket, object_key, temp_file
            )
        except ClientError as error:
            message = f"Unable to download {horizon_object}: {error}"
            context.log.error(message)
            raise

        size_bytes = temp_file.tell()
        context.log.info("Downloaded %s bytes", size_bytes)

        temp_file.seek(0)
        context.log.info(
            "Uploading temporary file to %s with same object key",
            destination_object,
        )
        try:
            destination_resource.get_client().upload_fileobj(
                temp_file, destination_bucket, object_key
            )
        except ClientError as error:
            message = f"Unable to upload to {destination_object}: {error}"
            context.log.error(message)
            raise


def _execute_statements(cursor, statements: Iterable[str]) -> None:
    """Execute the provided SQL statements sequentially."""

    for statement in statements:
        cursor.execute(statement)


@asset(group_name=_constants.GROUP_NAME, compute_kind=constants.S3)
def sninja_flighting_feed_file(
    context: dagster.AssetExecutionContext,
    horizon_s3_resource: s3.S3Resource,
    s3_resource: s3.S3Resource,
) -> CopiedFileInfo:
    """Ensures the Horizon Media file exists and copies it to the SharkNinja S3 bucket."""

    source_bucket = _require_env_var(context, _SOURCE_BUCKET_ENV)
    destination_bucket = _require_env_var(context, _DESTINATION_BUCKET_ENV)
    object_key = _constants.SOURCE_KEY

    context.log.info(
        "Checking for Horizon Media file at s3://%s/%s",
        source_bucket,
        object_key,
    )
    _ensure_horizon_file_exists(
        context, horizon_s3_resource, source_bucket, object_key
    )

    context.log.info("File found. Copying to SharkNinja managed bucket")
    destination = CopiedFileInfo(bucket=destination_bucket, key=object_key)
    _copy_between_buckets(
        context,
        horizon_s3_resource,
        s3_resource,
        source_bucket,
        destination,
    )

    context.log.info(
        "File copied to s3://%s/%s", destination.bucket, destination.key
    )
    return destination


@asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.SNOWFLAKE,
    ins={"copied_file": AssetIn(key=AssetKey("sninja_flighting_feed_file"))},
)
def load_sninja_flighting_feed_actuals(
    context: dagster.AssetExecutionContext,
    snowflake: SnowflakeResource,
    s3_resource: s3.S3Resource,
    copied_file: CopiedFileInfo,
) -> None:
    """Creates the Horizon Media table and loads the copied CSV into Snowflake."""

    database = _require_env_var(context, "SNOWFLAKE_DATABASE")
    bucket_name = copied_file.bucket
    object_key = copied_file.key
    context.log.info("Opening Snowflake connection for Horizon Media load")
    with snowflake.get_connection() as connection:
        with connection.cursor() as cursor:
            context.log.info(
                "Preparing Snowflake database, schema, and warehouse"
            )
            _execute_statements(
                cursor,
                (
                    f"USE DATABASE {database}",
                    f"CREATE SCHEMA IF NOT EXISTS {_constants.SCHEMA_NAME}",
                    f"USE SCHEMA {_constants.SCHEMA_NAME}",
                    f"USE WAREHOUSE {_constants.WAREHOUSE}",
                ),
            )

            dataframe = _read_horizon_dataframe(
                context, s3_resource, bucket_name, object_key
            )
            context.log.info(
                "Loaded %s rows and %s columns into DataFrame",
                len(dataframe.index),
                len(dataframe.columns),
            )
            if dataframe.empty:
                message = (
                    "Horizon Media CSV is empty (0 rows). "
                    "Aborting to avoid replacing the table with no data."
                )
                context.log.error(message)
                raise ValueError(message)
            context.log.info(
                "CSV columns detected: %s", list(dataframe.columns)
            )

            loaded_at = datetime.now(timezone.utc).isoformat()
            context.log.info(
                "Adding LOADED_AT column with timestamp %s", loaded_at
            )
            dataframe["LOADED_AT"] = loaded_at

            context.log.info(
                "Dropping existing table %s if it exists",
                _constants.TABLE_NAME,
            )
            cursor.execute(f"DROP TABLE IF EXISTS {_constants.TABLE_NAME}")

            context.log.info(
                "Creating table %s with %s VARCHAR columns",
                _constants.TABLE_NAME,
                len(dataframe.columns),
            )
            cursor.execute(_build_create_table_sql(list(dataframe.columns)))

            context.log.info(
                "Writing DataFrame to Snowflake table %s using write_pandas",
                _constants.TABLE_NAME,
            )
            write_success, chunk_count, inserted_rows, _ = write_pandas(
                connection,
                dataframe,
                _constants.TABLE_NAME,
                quote_identifiers=False,
                auto_create_table=False,
            )
            if not write_success:
                message = "write_pandas reported failure while loading Horizon Media data"
                context.log.error(message)
                raise RuntimeError(message)
            context.log.info(
                "write_pandas inserted %s rows across %s chunk(s)",
                inserted_rows,
                chunk_count,
            )

            connection.commit()
            context.log.info(
                "Horizon Media data successfully loaded into %s",
                _constants.TABLE_NAME,
            )
            context.add_output_metadata(
                {
                    "row_count": MetadataValue.int(inserted_rows),
                    "column_count": MetadataValue.int(len(dataframe.columns)),
                    "loaded_at": MetadataValue.text(loaded_at),
                }
            )
