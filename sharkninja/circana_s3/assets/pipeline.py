"""Circana market-share data, ingested from S3 into Snowflake.

Four assets are produced:
- ``circana_brand``: standard Brand Level CSV files (excludes Cookware/Cutlery).
- ``circana_item``: standard Item Level CSV files (excludes Cookware/Cutlery).
- ``circana_cookware_cutlery_brand``: Cookware and Cutlery Brand Level CSV files.
- ``circana_cookware_cutlery_item``: Cookware and Cutlery Item Level CSV files.

Each run checks S3 ETags against a ``_LOAD_HISTORY`` table and only
downloads files that are new or changed since the last load. Every delivery
is kept, so a new delivery adds rows alongside earlier ones.
"""

import dataclasses
import io
import re
from typing import Any, Sequence

import dagster_snowflake
import pandas as pd
from dagster_aws import s3 as aws_s3

import dagster as dg
from sharkninja.circana_s3 import _constants, _snowflake
from sharkninja.common import constants, s3
from sharkninja.common import snowflake as sf
from sharkninja.common import utils


@dg.asset(
    name="circana_brand",
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.SNOWFLAKE,
)
def circana_brand_asset(
    context: dg.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    new_s3_resource: aws_s3.S3Resource,
) -> dg.MaterializeResult:
    """Circana standard Brand Level market-share data, excluding Cookware and Cutlery."""
    s3_client = new_s3_resource.get_client()
    files = _list_files_with_etags(
        s3_client,
        _constants.BUCKET,
        _constants.PREFIXES,
        _constants.BRAND_PATTERN,
        context,
    )
    files = _filter_by_category(
        files, exclude_categories=_constants.COOKWARE_CUTLERY_CATEGORIES
    )
    return _ingest_files(
        context, snowflake, s3_client, files, _constants.BRAND_TABLE
    )


@dg.asset(
    name="circana_item",
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.SNOWFLAKE,
)
def circana_item_asset(
    context: dg.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    new_s3_resource: aws_s3.S3Resource,
) -> dg.MaterializeResult:
    """Circana standard Item Level market-share data, excluding Cookware and Cutlery."""
    s3_client = new_s3_resource.get_client()
    files = _list_files_with_etags(
        s3_client,
        _constants.BUCKET,
        _constants.PREFIXES,
        _constants.ITEM_PATTERN,
        context,
    )
    files = _filter_by_category(
        files, exclude_categories=_constants.COOKWARE_CUTLERY_CATEGORIES
    )
    return _ingest_files(
        context, snowflake, s3_client, files, _constants.ITEM_TABLE
    )


@dg.asset(
    name="circana_cookware_cutlery_brand",
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.SNOWFLAKE,
)
def circana_cookware_cutlery_brand_asset(
    context: dg.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    new_s3_resource: aws_s3.S3Resource,
) -> dg.MaterializeResult:
    """Circana Cookware and Cutlery Brand Level market-share data."""
    s3_client = new_s3_resource.get_client()
    files = _list_files_with_etags(
        s3_client,
        _constants.BUCKET,
        _constants.PREFIXES,
        _constants.BRAND_PATTERN,
        context,
    )
    files = _filter_by_category(
        files, include_categories=_constants.COOKWARE_CUTLERY_CATEGORIES
    )
    return _ingest_files(
        context,
        snowflake,
        s3_client,
        files,
        _constants.COOKWARE_CUTLERY_BRAND_TABLE,
    )


@dg.asset(
    name="circana_cookware_cutlery_item",
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.SNOWFLAKE,
)
def circana_cookware_cutlery_item_asset(
    context: dg.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    new_s3_resource: aws_s3.S3Resource,
) -> dg.MaterializeResult:
    """Circana Cookware and Cutlery Item Level market-share data."""
    s3_client = new_s3_resource.get_client()
    files = _list_files_with_etags(
        s3_client,
        _constants.BUCKET,
        _constants.PREFIXES,
        _constants.ITEM_PATTERN,
        context,
    )
    files = _filter_by_category(
        files, include_categories=_constants.COOKWARE_CUTLERY_CATEGORIES
    )
    return _ingest_files(
        context,
        snowflake,
        s3_client,
        files,
        _constants.COOKWARE_CUTLERY_ITEM_TABLE,
    )


def _ingest_files(
    context: dg.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    s3_client: Any,
    files: list[dict[str, str]],
    table_name: str,
) -> dg.MaterializeResult:
    """Downloads and loads only new or changed Circana CSV files.

    Compares S3 ETags against the load-history table to decide which files
    need loading. Every delivery is kept; a changed file replaces only its
    own earlier rows.
    """
    if not files:
        raise RuntimeError(
            f"No matching files found for table {table_name} in "
            f"s3://{_constants.BUCKET}/"
        )

    database = _get_database()

    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_and_set_schema()
        client.create_history_table()

        loaded_etags = client.get_loaded_etags(table_name)
        new_files = [
            f for f in files if loaded_etags.get(f["key"]) != f["etag"]
        ]

        if not new_files:
            context.log.info(
                "All %d files already loaded, nothing to do", len(files)
            )
        else:
            context.log.info(
                "%d of %d files are new or changed", len(new_files), len(files)
            )

        target = _LoadTarget(client, conn, database, table_name)
        total_rows = 0
        for file_info in new_files:
            total_rows += _load_single_file(
                target, s3_client, file_info, context
            )

    return dg.MaterializeResult(
        metadata={
            "row_count": dg.MetadataValue.int(total_rows),
            "file_count": dg.MetadataValue.int(len(new_files)),
            "skipped_count": dg.MetadataValue.int(len(files) - len(new_files)),
            "snowflake_table": dg.MetadataValue.text(
                f"{database}.{_constants.SCHEMA}.{table_name}"
            ),
        }
    )


def _load_single_file(
    target: "_LoadTarget",
    s3_client: Any,
    file_info: dict[str, str],
    context: dg.AssetExecutionContext,
) -> int:
    """Rows loaded from one file, after staging it and aligning the landing
    table's columns with the file's header.
    """
    client, table_name = target.client, target.table_name
    key = file_info["key"]
    basename = key.rsplit("/", maxsplit=1)[-1]

    csv_bytes = s3.download_s3_bytes(s3_client, _constants.BUCKET, key)
    context.log.info(
        "Downloaded %d bytes from s3://%s/%s",
        len(csv_bytes),
        _constants.BUCKET,
        key,
    )

    file_df = _parse_csv(csv_bytes, key)

    num_staged = sf.write_pandas_to_temp_table(
        target.conn, file_df, target.database, _constants.SCHEMA, table_name
    )
    staging_table = f"_STG_{table_name}"

    if client.table_exists(table_name):
        _add_missing_columns(client, table_name, file_df.columns.tolist())
    else:
        client.create_table_from_staging(table_name, staging_table)

    client.load_file(
        table_name,
        staging_table,
        file_df.columns.tolist(),
        {"key": key, "etag": file_info["etag"], "file_source": basename},
    )

    context.log.info("Loaded %d rows from %s", num_staged, basename)
    return num_staged


def _parse_csv(csv_bytes: bytes, key: str) -> pd.DataFrame:
    """A cleaned DataFrame from a single Circana CSV file, with its source
    filename columns added.
    """
    # Circana uses "None" as an attribute label (e.g. Blade Coating), so only
    # empty cells are treated as missing.
    file_df = pd.read_csv(
        io.BytesIO(csv_bytes),
        dtype=str,
        keep_default_na=False,
        na_values=[""],
        encoding="utf-8-sig",
    )

    original_columns = file_df.columns.tolist()
    file_df.columns = pd.Index(
        [
            utils.replace_non_alpha_numeric(
                c, symbol_map=constants.DEFAULT_SYMBOL_MAP
            )
            for c in original_columns
        ]
    )

    unnamed = file_df.columns.str.match(r"^UNNAMED_\d+$")
    if unnamed.any():
        file_df = file_df.loc[:, ~unnamed]

    file_df = file_df.dropna(axis=1, how="all")
    file_df = file_df.dropna(how="all")

    if file_df.empty:
        raise RuntimeError(f"s3://{_constants.BUCKET}/{key} has no data rows")
    if file_df.columns.duplicated().any():
        raise RuntimeError(
            "Column normalization produced duplicate names in "
            f"{key}: "
            f"{file_df.columns[file_df.columns.duplicated()].unique().tolist()}"
        )

    basename = key.rsplit("/", maxsplit=1)[-1]
    file_df[_constants.RAW_FILENAME_COLUMN] = _snowflake.raw_filename(key)
    file_df[_constants.FILE_SOURCE_COLUMN] = basename

    return file_df


def _add_missing_columns(
    client: _snowflake.Client, table_name: str, file_columns: list[str]
) -> None:
    """Adds the file's columns that the landing table does not have yet, so
    a new Circana attribute lands without a manual migration.
    """
    existing = {c.upper() for c in client.get_column_names(table_name)}
    for column in file_columns:
        if column.upper() not in existing:
            client.add_varchar_column(table_name, column)


# -- S3 helpers ---------------------------------------------------------------


def _list_files_with_etags(
    s3_client: Any,
    bucket: str,
    prefixes: Sequence[str],
    file_pattern: str,
    context: dg.AssetExecutionContext,
) -> list[dict[str, str]]:
    """All S3 keys with ETags across *prefixes* whose basename matches *file_pattern*."""
    compiled = re.compile(file_pattern)
    matched: list[dict[str, str]] = []

    for prefix in prefixes:
        continuation_token: str | None = None
        while True:
            kwargs: dict[str, str] = {"Bucket": bucket, "Prefix": prefix}
            if continuation_token:
                kwargs["ContinuationToken"] = continuation_token

            response = s3_client.list_objects_v2(**kwargs)
            for obj in response.get("Contents", []):
                key: str = obj["Key"]
                basename = key.rsplit("/", maxsplit=1)[-1]
                if compiled.search(basename):
                    matched.append({"key": key, "etag": obj["ETag"]})

            if not response.get("IsTruncated"):
                break
            continuation_token = response.get("NextContinuationToken")

    matched.sort(key=lambda f: f["key"])
    context.log.info(
        "Matched %d file(s) across prefixes %s", len(matched), list(prefixes)
    )
    return matched


def _filter_by_category(
    files: list[dict[str, str]],
    include_categories: Sequence[str] = (),
    exclude_categories: Sequence[str] = (),
) -> list[dict[str, str]]:
    """Filters file dicts by category name appearing in the S3 key basename."""
    if include_categories:
        files = [
            f
            for f in files
            if any(
                cat in f["key"].rsplit("/", maxsplit=1)[-1]
                for cat in include_categories
            )
        ]
    if exclude_categories:
        files = [
            f
            for f in files
            if not any(
                cat in f["key"].rsplit("/", maxsplit=1)[-1]
                for cat in exclude_categories
            )
        ]
    return files


def _get_database() -> str:
    """Resolved SNOWFLAKE_DATABASE, upper-cased."""
    database = dg.EnvVar("SNOWFLAKE_DATABASE").get_value()
    if not database:
        raise RuntimeError(
            "SNOWFLAKE_DATABASE environment variable is not set"
        )
    return database.upper()


@dataclasses.dataclass(frozen=True)
class _LoadTarget:
    """The Snowflake connection and landing table that files are loaded into."""

    client: _snowflake.Client
    conn: Any
    database: str
    table_name: str
