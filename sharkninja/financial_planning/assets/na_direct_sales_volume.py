"""This module contains NA direct data ingestion assets."""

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
from sharkninja.financial_planning.resources import utils as _utils

DATA_SET_DEF: Final = division.PartitionedDataSetDef(
    _constants.FINANCIAL_PLANNING,
    "na_direct_sales_volume",
)

_FILE_NAME_TEMPLATE: Final = string.Template("NA direct Sales Volume.xlsx")
_PARTITIONS_DEF: Final = dagster.DailyPartitionsDefinition(
    # Setting `end_offset=1` allows the file having the current date in its name
    start_date="2025-10-01",
    end_offset=1,
)

SFTP_DIRECTORY: Final = pathlib.Path("/Finance_FP&O_for_Data_Team")

_DOWNLOAD_DIR: Final = pathlib.Path(".")
_FILE_PREFIX: Final = "NA Direct Sales Volume"


S3_ROOT = DATA_SET_DEF.path.as_posix() + "/"
_S3_DIR = DATA_SET_DEF.path.as_posix() + "/"


@dagster.asset(
    compute_kind=constants.SFTP,
    partitions_def=_PARTITIONS_DEF,
)
def na_direct_sales_volume_local(
    context: dagster.AssetExecutionContext,
    finance_planning_sftp_resource: sftp.Resource,
):
    """A raw file on the local file system."""

    source_file = context.run.tags.get("na_direct_sales_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'na_direct_sales_source_file'. "
            "This asset must be launched by the sensor that sets "
            "tags={'na_direct_sales_source_file': <filename>}."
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
    deps=[dagster.AssetKey("na_direct_sales_volume_local")],
)
def na_direct_sales_volume_gzipped(
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """Convert downloaded Excel to gzipped CSV."""

    source_file = context.run.tags.get("na_direct_sales_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'na_direct_sales_source_file'."
        )

    na_direct_sales_volume_local_path = _DOWNLOAD_DIR / source_file

    if not na_direct_sales_volume_local_path.exists():
        context.log.info("No file found. Skipping conversion.")

    context.log.debug(
        f"Converting na direct sales `{na_direct_sales_volume_local_path}` to CSV"
    )
    excel_df = pd.read_excel(
        na_direct_sales_volume_local_path,
        sheet_name="Sheet1",
        skiprows=3,
    )

    excel_df = _utils.drop_first_blank_column(excel_df)

    excel_df.columns = _utils.normalize_columns(excel_df.columns)

    excel_df_column_renamed = excel_df.rename(
        columns={
            "sku": "sku",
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
    )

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

    for floatcol in float_columns:
        if floatcol in excel_df_column_renamed.columns:
            excel_df_column_renamed[floatcol] = pd.to_numeric(
                excel_df_column_renamed[floatcol], errors="coerce"
            ).astype("Float64")

    assert na_direct_sales_volume_local_path is not None
    na_direct_csv_path = na_direct_sales_volume_local_path.with_suffix(
        division.COMPRESSED_CSV
    )
    excel_df_column_renamed.to_csv(
        na_direct_csv_path,
        index=False,
        compression="gzip",
        float_format="%.6f",
    )

    context.log.info(f"NA direct Sales gziped file path {na_direct_csv_path}")
    return na_direct_csv_path


@dagster.asset(
    compute_kind=constants.S3,
    partitions_def=_PARTITIONS_DEF,
    deps=[dagster.AssetKey("na_direct_sales_volume_gzipped")],
)
def copy_na_direct_sales_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """Copy gzipped file to S3."""

    source_file = context.run.tags.get("na_direct_sales_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'na_direct_sales_source_file'."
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
    deps=[copy_na_direct_sales_s3_bucket],
)
def load_na_direct_sales_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Ingest data in a Snowflake table (file already uploaded to S3)."""

    source_file = context.run.tags.get("na_direct_sales_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'na_direct_sales_source_file'."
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

        snowflake_client.copy_file_into_table(
            gz_name,
            cast(division.PartitionDef, partition_def),
            local_file_path=_DOWNLOAD_DIR / gz_name,
        )


@dagster.asset(
    deps=[load_na_direct_sales_snowflake_table],
    automation_condition=dagster.AutomationCondition.eager(),
)
def na_direct_sales_dbt_refresh_trigger(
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
