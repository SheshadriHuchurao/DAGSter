"""OMD media data, ingested from S3 into Snowflake."""

import io
from typing import Any

import dagster_snowflake
import pandas as pd
from dagster_aws import s3 as aws_s3

import dagster as dg
from sharkninja.common import constants, s3
from sharkninja.common import snowflake as sf
from sharkninja.common import utils
from sharkninja.omd_media import _constants


@dg.asset(
    name=_constants.ASSET_NAME,
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.SNOWFLAKE,
)
def omd_media_asset(
    context: dg.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    new_s3_resource: aws_s3.S3Resource,
) -> dg.MaterializeResult:
    """OMD media spend data loaded from a CSV file on S3."""
    omd_s3_key, etag, csv_bytes = _download_source(
        new_s3_resource.get_client(), context
    )

    database = dg.EnvVar("SNOWFLAKE_DATABASE").get_value()
    if not database:
        raise RuntimeError(
            "SNOWFLAKE_DATABASE environment variable is not set"
        )
    database = database.upper()

    omd_df = _parse_csv(csv_bytes, context)

    _reserved = {"_RAW_FILENAME", "_LOADED_AT"}
    conflicts = _reserved & set(omd_df.columns)
    if conflicts:
        raise RuntimeError(
            f"Source columns conflict with reserved metadata names: {conflicts}"
        )

    omd_df["_RAW_FILENAME"] = f"s3://{_constants.BUCKET}/{omd_s3_key}"
    omd_df["_LOADED_AT"] = pd.Timestamp.now(tz="UTC")

    if omd_df.columns.duplicated().any():
        raise RuntimeError(
            "Column normalization produced duplicate names: "
            f"{omd_df.columns[omd_df.columns.duplicated()].unique().tolist()}"
        )

    context.log.info(
        "Final shape: %d rows x %d columns",
        len(omd_df),
        len(omd_df.columns),
    )
    context.log.debug("Columns: %s", omd_df.columns.tolist())

    with snowflake.get_connection() as conn:
        sf.ensure_schema(conn, database, _constants.SCHEMA, logger=context.log)
        num_staged = sf.write_pandas_to_temp_table(
            conn,
            omd_df,
            database,
            _constants.SCHEMA,
            _constants.TABLE,
        )
        context.log.info("Staged %d rows into temp table", num_staged)
        omd_table = sf.snowflake_fqn(
            database, _constants.SCHEMA, _constants.TABLE
        )
        omd_staging = sf.snowflake_fqn(
            database, _constants.SCHEMA, f"_STG_{_constants.TABLE}"
        )
        sf.replace_table_with_copy_grants(
            conn, omd_table, omd_staging, logger=context.log
        )
        sf.alter_column_set_not_null(
            conn, omd_table, "_LOADED_AT", logger=context.log
        )
        context.log.info("Loaded %d rows into %s", len(omd_df), omd_table)

    return dg.MaterializeResult(
        metadata={
            "row_count": dg.MetadataValue.int(len(omd_df)),
            "column_count": dg.MetadataValue.int(len(omd_df.columns)),
            "s3_key": dg.MetadataValue.text(omd_s3_key),
            "s3_etag": dg.MetadataValue.text(etag),
            "snowflake_table": dg.MetadataValue.text(
                f"{database}.{_constants.SCHEMA}.{_constants.TABLE}"
            ),
        }
    )


def _download_source(
    s3_client: Any, context: dg.AssetExecutionContext
) -> tuple[str, str, bytes]:
    """The latest OMD CSV from S3, with its key and ETag."""
    omd_s3_key = s3.find_latest_s3_file_by_name(
        s3_client,
        _constants.BUCKET,
        _constants.PREFIX,
        _constants.FILE_PATTERN,
        logger=context.log,
    )
    if not omd_s3_key:
        raise RuntimeError(
            f"No file matching {_constants.FILE_PATTERN!r} "
            f"under s3://{_constants.BUCKET}/{_constants.PREFIX}"
        )

    etag = s3.get_s3_etag(s3_client, _constants.BUCKET, omd_s3_key)
    csv_bytes = s3.download_s3_bytes(s3_client, _constants.BUCKET, omd_s3_key)
    context.log.info(
        "Downloaded %d bytes from s3://%s/%s (ETag=%s)",
        len(csv_bytes),
        _constants.BUCKET,
        omd_s3_key,
        etag,
    )
    return omd_s3_key, etag, csv_bytes


def _parse_csv(
    csv_bytes: bytes, context: dg.AssetExecutionContext
) -> pd.DataFrame:
    """A cleaned DataFrame from the OMD CSV file."""
    omd_df = pd.read_csv(
        io.BytesIO(csv_bytes), dtype=str, keep_default_na=True
    )

    raw_rows, raw_cols = omd_df.shape
    context.log.info("Raw CSV shape: %d rows x %d columns", raw_rows, raw_cols)

    original_columns = omd_df.columns.tolist()
    omd_df.columns = pd.Index(
        [
            utils.replace_non_alpha_numeric(
                c, symbol_map=constants.DEFAULT_SYMBOL_MAP
            )
            for c in original_columns
        ]
    )
    changed = [
        (orig, norm)
        for orig, norm in zip(original_columns, omd_df.columns)
        if orig != norm
    ]
    if changed:
        context.log.debug(
            "Normalization renamed %d column(s): %s", len(changed), changed
        )

    unnamed = omd_df.columns.str.match(r"^UNNAMED_\d+$")
    if unnamed.any():
        context.log.info("Dropping %d UNNAMED columns", unnamed.sum())
        omd_df = omd_df.loc[:, ~unnamed]

    null_cols = omd_df.columns[omd_df.isna().all()].tolist()
    if null_cols:
        context.log.debug(
            "%d all-null columns preserved: %s", len(null_cols), null_cols
        )

    rows_before = len(omd_df)
    omd_df = omd_df.dropna(how="all")
    omd_dropped = rows_before - len(omd_df)
    if omd_dropped:
        context.log.info("Dropped %d all-null rows", omd_dropped)

    if omd_df.empty:
        raise RuntimeError(
            f"CSV contained no data rows after cleanup "
            f"(raw shape was {raw_rows}x{raw_cols})."
        )

    return omd_df
