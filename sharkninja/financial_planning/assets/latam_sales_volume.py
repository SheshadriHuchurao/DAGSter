"""This module contains LATAM data ingestion assets."""

# pylint: disable=R0801
import pathlib
import posixpath
import string
from pathlib import PurePosixPath
from types import SimpleNamespace
from typing import Final, cast

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import constants, dbt, division, env_id, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.financial_planning import _constants
from sharkninja.financial_planning.assets import _workbook_reader
from sharkninja.financial_planning.resources import utils as _utils

DATA_SET_DEF: Final = division.PartitionedDataSetDef(
    _constants.FINANCIAL_PLANNING,
    "latam_sales_volume",
)

_FILE_NAME_TEMPLATE: Final = string.Template("LATAM Sales Volume.xlsx")
_PARTITIONS_DEF: Final = dagster.DailyPartitionsDefinition(
    # Setting `end_offset=1` allows the file having the current date in its name
    start_date="2025-10-01",
    end_offset=1,
)

SFTP_DIRECTORY: Final = pathlib.Path("/Finance_FP&O_for_Data_Team")

_DOWNLOAD_DIR: Final = pathlib.Path(".")
# The header is row 4 (`skiprows` skips 3 rows), so data starts at row 5.
_FIRST_DATA_ROW: Final = 5
_FILE_PREFIX: Final = "LATAM Sales Volume"


# The normalized sheet headers and their table columns. The job ignores other
# sheet columns. The job fails when a declared column is missing.
_COLUMN_NAMES: Final = {
    "sku": "sku",
    "mexico tag": "mexico_tag",
    "jan": "jan",
    "feb": "feb",
    "mar": "mar",
    "apr": "apr",
    "may": "may",
    "jun": "jun",
    "jul": "jul",
    "aug": "aug",
    "sep": "sep",
    "oct": "oct",
    "nov": "nov",
    "dec": "dec",
    "full year": "full_year",
    "month": "month",
    "year": "year",
    "purpose": "purpose",
}

S3_ROOT = DATA_SET_DEF.path.as_posix() + "/"
_S3_DIR = DATA_SET_DEF.path.as_posix() + "/"


@dagster.asset(
    compute_kind=constants.SFTP,
    partitions_def=_PARTITIONS_DEF,
)
def latam_sales_volume_local(
    context: dagster.AssetExecutionContext,
    finance_planning_sftp_resource: sftp.Resource,
):
    """A raw file on the local file system."""

    source_file = context.run.tags.get("latam_sales_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'latam_sales_source_file'. "
            "This asset must be launched by the sensor that sets "
            "tags={'latam_sales_source_file': <filename>}."
        )

    remote_path = PurePosixPath(
        posixpath.join(str(SFTP_DIRECTORY), str(source_file))
    ).as_posix()

    context.log.info(f"Downloading file from SFTP: {remote_path}")

    utils.download_file_from_sftp(
        context=context,
        sftp_file_path=pathlib.Path(remote_path),
        sftp_resource=finance_planning_sftp_resource,
        download_dir=_DOWNLOAD_DIR,
    )

    context.log.info(
        f"Downloaded '{source_file}' to local dir: {_DOWNLOAD_DIR}"
    )


@dagster.asset(
    partitions_def=_PARTITIONS_DEF,
    deps=[dagster.AssetKey("latam_sales_volume_local")],
)
def latam_sales_volume_gzipped(
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """Convert downloaded Excel to gzipped CSV."""

    source_file = context.run.tags.get("latam_sales_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'latam_sales_source_file'."
        )

    latam_sales_volume_local_path = _DOWNLOAD_DIR / source_file

    if not latam_sales_volume_local_path.exists():
        raise dagster.Failure(f"No file found: `{source_file}`")

    context.log.debug(
        f"Converting LATAM Sales `{latam_sales_volume_local_path}` to CSV"
    )
    unreadable = _workbook_reader.unreadable_cells(
        latam_sales_volume_local_path,
        "Sheet1",
        columns=_COLUMN_NAMES.values(),
    )
    if unreadable:
        # pandas reads these cells as empty, so they would load as NULL.
        raise dagster.Failure(
            f"`{source_file}` has an Excel error or a formula without a "
            f"result: {unreadable[:20]}"
        )
    # `header=None` keeps the headers as delivered. pandas would otherwise
    # read a second `Jan` as `Jan.1`, and the repeated-column check would
    # not see it.
    excel_df = pd.read_excel(
        latam_sales_volume_local_path,
        sheet_name="Sheet1",
        skiprows=3,
        header=None,
        # Read text so each value stays as delivered. Only an empty cell is
        # missing, so `n/a` or `NA` fails the number check below.
        dtype=str,
        keep_default_na=False,
        na_values=[""],
    )
    excel_df.columns = pd.Index(excel_df.iloc[0].tolist())
    excel_df = excel_df.iloc[1:].reset_index(drop=True)

    excel_df = _utils.drop_first_blank_column(excel_df)

    excel_df.columns = _utils.normalize_columns(excel_df.columns)

    # Drop undeclared columns first, so one such as `Full_Year` cannot
    # duplicate a renamed column.
    ignored = [name for name in excel_df.columns if name not in _COLUMN_NAMES]
    if ignored:
        context.log.warning(f"Sheet columns not loaded: {ignored}")
    excel_df = excel_df.loc[:, excel_df.columns.isin(_COLUMN_NAMES)]
    excel_df_column_renamed = excel_df.rename(columns=_COLUMN_NAMES)
    _fail_on_repeated_columns(source_file, excel_df_column_renamed)
    absent = [
        column
        for column in _COLUMN_NAMES.values()
        if column not in excel_df_column_renamed.columns
    ]
    if absent:
        raise dagster.Failure(f"`{source_file}` has no column {absent}")

    float_columns = [
        "jan",
        "feb",
        "mar",
        "apr",
        "may",
        "jun",
        "jul",
        "aug",
        "sep",
        "oct",
        "nov",
        "dec",
        "full_year",
    ]

    bad_cells = []
    for floatcol in float_columns:
        raw = excel_df_column_renamed[floatcol]
        numeric = pd.to_numeric(raw, errors="coerce")
        # A value that is not a number would otherwise load as NULL.
        bad_cells += [
            f"{floatcol}[{index + _FIRST_DATA_ROW}]={raw[index]!r}"
            for index in raw.index[numeric.isna() & raw.notna()]
        ]
        excel_df_column_renamed[floatcol] = numeric.astype("Float64")
    if bad_cells:
        raise dagster.Failure(
            f"`{source_file}` has values that are not numbers: "
            f"{bad_cells[:20]}"
        )

    assert latam_sales_volume_local_path is not None
    latam_csv_path = latam_sales_volume_local_path.with_suffix(
        division.COMPRESSED_CSV
    )
    # A row can have values only in undeclared columns, such as notes. It is
    # blank in the declared columns, so it is not written.
    rows = excel_df_column_renamed[list(_COLUMN_NAMES.values())].dropna(
        how="all"
    )
    if rows.empty:
        raise dagster.Failure(f"`{source_file}` has no data rows")
    rows.to_csv(
        latam_csv_path,
        index=False,
        compression="gzip",
        float_format="%.6f",
    )

    context.log.info(f"LATAM Sales gziped file path {latam_csv_path}")
    return latam_csv_path


@dagster.asset(
    compute_kind=constants.S3,
    partitions_def=_PARTITIONS_DEF,
    deps=[dagster.AssetKey("latam_sales_volume_gzipped")],
)
def copy_latam_sales_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """Copy gzipped file to S3."""

    source_file = context.run.tags.get("latam_sales_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'latam_sales_source_file'."
        )

    local_excel_path = _DOWNLOAD_DIR / source_file
    gzipped_path = local_excel_path.with_suffix(division.COMPRESSED_CSV)

    if not gzipped_path.exists():
        raise FileNotFoundError(
            f"Expected gzipped CSV not found: {gzipped_path}"
        )

    s3_key = posixpath.join(_S3_DIR, gzipped_path.name)
    s3_dir_path = SimpleNamespace(path=s3_key)

    utils.upload_file_to_s3(
        s3_resource,
        cast("division.FileDef", s3_dir_path),
        cast(pathlib.Path, gzipped_path),
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_PARTITIONS_DEF,
    deps=[copy_latam_sales_s3_bucket],
)
def load_latam_sales_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Ingest data in a Snowflake table (file already uploaded to S3)."""

    source_file = context.run.tags.get("latam_sales_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'latam_sales_source_file'."
        )

    gz_name = (
        (_DOWNLOAD_DIR / source_file).with_suffix(division.COMPRESSED_CSV).name
    )

    object.__setattr__(
        DATA_SET_DEF, "path", PurePosixPath(DATA_SET_DEF.path.as_posix())
    )

    partition_def = SimpleNamespace(path_relative_to_data_set=gz_name)
    partition_def = cast("division.PartitionDef", partition_def)  # type: ignore[assignment]

    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, DATA_SET_DEF, connection
        )

        snowflake_client.create_table_declare_schema()
        missing = snowflake_client.missing_columns(_COLUMN_NAMES.values())
        if missing:
            raise dagster.Failure(
                f"`latam_sales_volume` has no column {missing}"
            )

        snowflake_client.copy_file_into_table(
            utils.escape_sql_literal(gz_name),
            cast(division.PartitionDef, partition_def),
            local_file_path=_DOWNLOAD_DIR / gz_name,
        )


@dagster.asset(
    deps=[load_latam_sales_snowflake_table],
    automation_condition=dagster.AutomationCondition.eager(),
)
def latam_sales_dbt_refresh_trigger(
    context: dagster.AssetExecutionContext,
) -> None:
    """Triggers the DBT refresh job after the Snowflake table is updated."""
    # prod job id: 1029968
    # test job id: 1029966
    job_id = (
        "1029968"
        if env_id.environment == env_id.Environment.PROD
        else "1029966"
    )
    dbt.trigger_dbt_job_run(context, job_id)


def _fail_on_repeated_columns(source_file: str, frame: pd.DataFrame) -> None:
    """Fails when two sheet headers map to one declared column, such as `Jan`
    and `JAN`, because `pd.to_numeric` then gets a frame, not a column."""
    repeated = sorted(set(frame.columns[frame.columns.duplicated()]))
    if repeated:
        raise dagster.Failure(f"`{source_file}` repeats the column {repeated}")
