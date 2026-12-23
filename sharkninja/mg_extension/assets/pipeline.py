"""Manning Gottlieb Extension data, ingested from S3 into Snowflake."""

import datetime
import io
from typing import Any

import dagster_snowflake
import pandas as pd
from dagster_aws import s3 as aws_s3

import dagster as dg
from sharkninja.common import constants, s3
from sharkninja.common import snowflake as sf
from sharkninja.common import utils
from sharkninja.mg_extension import _constants


@dg.asset(
    name=_constants.ASSET_NAME,
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.SNOWFLAKE,
)
def mg_extension_asset(
    context: dg.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    new_s3_resource: aws_s3.S3Resource,
) -> dg.MaterializeResult:
    """Manning Gottlieb Extension report data loaded from an Excel file on S3."""
    mg_s3_key, head, excel_bytes = _download_source(
        new_s3_resource.get_client(), context
    )

    database = dg.EnvVar("SNOWFLAKE_DATABASE").get_value()
    if not database:
        raise RuntimeError(
            "SNOWFLAKE_DATABASE environment variable is not set"
        )
    database = database.upper()

    file_age_hours = _warn_if_stale(head["LastModified"], mg_s3_key, context)

    mg_df = _parse_excel(excel_bytes, context)

    _reserved = {"_RAW_FILENAME", "_LOADED_AT"}
    conflicts = _reserved & set(mg_df.columns)
    if conflicts:
        raise RuntimeError(
            f"Source columns conflict with reserved metadata names: {conflicts}"
        )

    mg_df["_RAW_FILENAME"] = f"s3://{_constants.BUCKET}/{mg_s3_key}"
    mg_df["_LOADED_AT"] = pd.Timestamp.now(tz="UTC")

    if mg_df.columns.duplicated().any():
        raise RuntimeError(
            "Column normalization produced duplicate names: "
            f"{mg_df.columns[mg_df.columns.duplicated()].unique().tolist()}"
        )

    context.log.info(
        "Final shape: %d rows x %d columns",
        len(mg_df),
        len(mg_df.columns),
    )
    context.log.debug("Columns: %s", mg_df.columns.tolist())

    with snowflake.get_connection() as conn:
        sf.ensure_schema(conn, database, _constants.SCHEMA, logger=context.log)
        num_staged = sf.write_pandas_to_temp_table(
            conn,
            mg_df,
            database,
            _constants.SCHEMA,
            _constants.TABLE,
        )
        context.log.info("Staged %d rows into temp table", num_staged)
        mg_table = sf.snowflake_fqn(
            database, _constants.SCHEMA, _constants.TABLE
        )
        mg_staging = sf.snowflake_fqn(
            database, _constants.SCHEMA, f"_STG_{_constants.TABLE}"
        )
        sf.replace_table_with_copy_grants(
            conn, mg_table, mg_staging, logger=context.log
        )
        sf.alter_column_set_not_null(
            conn, mg_table, "_LOADED_AT", logger=context.log
        )
        context.log.info("Loaded %d rows into %s", len(mg_df), mg_table)

    return dg.MaterializeResult(
        metadata={
            "row_count": dg.MetadataValue.int(len(mg_df)),
            "column_count": dg.MetadataValue.int(len(mg_df.columns)),
            "s3_key": dg.MetadataValue.text(mg_s3_key),
            "s3_etag": dg.MetadataValue.text(head["ETag"]),
            "file_age_hours": dg.MetadataValue.float(file_age_hours),
            "snowflake_table": dg.MetadataValue.text(
                f"{database}.{_constants.SCHEMA}.{_constants.TABLE}"
            ),
        }
    )


def _download_source(
    s3_client: Any, context: dg.AssetExecutionContext
) -> tuple[str, dict[str, Any], bytes]:
    """The latest MG Extension Excel file from S3, with its key and head metadata."""
    mg_s3_key = _find_latest_export(s3_client, context)
    if not mg_s3_key:
        raise RuntimeError(
            f"No file matching {_constants.FILE_PATTERN!r} "
            f"under s3://{_constants.BUCKET}/{_constants.PREFIX}"
        )

    head = s3.get_s3_head(s3_client, _constants.BUCKET, mg_s3_key)
    excel_bytes = s3.download_s3_bytes(s3_client, _constants.BUCKET, mg_s3_key)
    context.log.info(
        "Downloaded %d bytes from s3://%s/%s (ETag=%s)",
        len(excel_bytes),
        _constants.BUCKET,
        mg_s3_key,
        head["ETag"],
    )
    return mg_s3_key, head, excel_bytes


def _warn_if_stale(
    last_modified: datetime.datetime,
    mg_s3_key: str,
    context: dg.AssetExecutionContext,
) -> float:
    """The age in hours of the source file, logging a warning when it is stale."""
    age_hours = (
        datetime.datetime.now(datetime.timezone.utc) - last_modified
    ).total_seconds() / 3600
    if age_hours > _constants.FRESHNESS_WARN_HOURS:
        context.log.warning(
            "Source file s3://%s/%s is %.1f hours old (limit %d hours). "
            "Verify the drop time and the schedule of the Dagster job.",
            _constants.BUCKET,
            mg_s3_key,
            age_hours,
            _constants.FRESHNESS_WARN_HOURS,
        )
    return age_hours


def _parse_excel(
    excel_bytes: bytes, context: dg.AssetExecutionContext
) -> pd.DataFrame:
    """A cleaned DataFrame from the MG Extension Excel file."""
    buf = io.BytesIO(excel_bytes)
    excel_file = pd.ExcelFile(buf, engine="openpyxl")

    if _constants.EXCEL_SHEET not in excel_file.sheet_names:
        raise RuntimeError(
            f"Sheet '{_constants.EXCEL_SHEET}' not found; "
            f"available sheets: {excel_file.sheet_names}"
        )

    mg_df = pd.read_excel(
        excel_file,
        sheet_name=_constants.EXCEL_SHEET,
        header=_constants.EXCEL_HEADER_ROW,
        dtype=str,
    )

    raw_rows, raw_cols = mg_df.shape
    context.log.info(
        "Raw Excel shape: %d rows x %d columns", raw_rows, raw_cols
    )

    original_columns = mg_df.columns.tolist()
    mg_df.columns = pd.Index(
        [
            utils.replace_non_alpha_numeric(
                c, symbol_map=constants.DEFAULT_SYMBOL_MAP
            )
            for c in original_columns
        ]
    )
    changed = [
        (orig, norm)
        for orig, norm in zip(original_columns, mg_df.columns)
        if orig != norm
    ]
    if changed:
        context.log.debug(
            "Normalization renamed %d column(s): %s", len(changed), changed
        )

    unnamed = mg_df.columns.str.match(r"^UNNAMED_\d+$")
    if unnamed.any():
        context.log.info("Dropping %d UNNAMED columns", unnamed.sum())
        mg_df = mg_df.loc[:, ~unnamed]

    null_cols = mg_df.columns[mg_df.isna().all()].tolist()
    if null_cols:
        context.log.debug(
            "%d all-null columns preserved: %s", len(null_cols), null_cols
        )

    rows_before = len(mg_df)
    mg_df = mg_df.dropna(how="all")
    mg_dropped = rows_before - len(mg_df)
    if mg_dropped:
        context.log.info("Dropped %d all-null rows", mg_dropped)

    if mg_df.empty:
        raise RuntimeError(
            f"Sheet '{_constants.EXCEL_SHEET}' contained no data rows "
            f"after cleanup (raw shape was {raw_rows}x{raw_cols})."
        )

    return mg_df


def _find_latest_export(
    s3_client: Any, context: dg.AssetExecutionContext
) -> str | None:
    """The S3 key of the file with the latest export date, or None when no file matches."""
    keys, scanned = s3.list_s3_keys_by_pattern(
        s3_client,
        _constants.BUCKET,
        _constants.PREFIX,
        _constants.FILE_PATTERN,
    )
    if not keys:
        return None
    latest = max(keys, key=_export_date)
    context.log.info(
        "Scanned %d key(s), matched %d; selected latest export: %s",
        scanned,
        len(keys),
        latest,
    )
    return latest


def _export_date(s3_key: str) -> str:
    """The export date at the end of an S3 key, as YYYYMMDD."""
    # The start date can change, so sorting the whole name can pick an older export.
    return s3_key.rsplit("-", maxsplit=1)[-1]
