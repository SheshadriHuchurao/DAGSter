"""This module contains fpo supplier allocation data ingestion assets."""

# pylint: disable=R0801
import pathlib
import posixpath
import string
import time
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
    "fpo_supplier_allocation",
)

_FILE_NAME_TEMPLATE: Final = string.Template("FPO_Supplier_File_${date}.xlsx")
_PARTITIONS_DEF: Final = dagster.DailyPartitionsDefinition(
    # Setting `end_offset=1` allows the file having the current date in its name
    # to be collected.
    start_date="2025-07-01",
    end_offset=1,
)

SFTP_DIRECTORY: Final = pathlib.Path("/Finance_FP&O_for_Data_Team")

_DOWNLOAD_DIR: Final = pathlib.Path(".")

S3_ROOT = DATA_SET_DEF.path.as_posix() + "/"
_S3_DIR = DATA_SET_DEF.path.as_posix() + "/"


@dagster.asset(compute_kind=constants.SFTP, partitions_def=_PARTITIONS_DEF)
def fpo_supplier_allocation_local(
    context: dagster.AssetExecutionContext,
    finance_planning_sftp_resource: sftp.Resource,
):
    """A raw file on the local file system."""

    source_file = context.run.tags.get("fpo_supplier_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'fpo_supplier_source_file'. "
            "This asset must be launched by the sensor that sets "
            "tags={'fpo_supplier_source_file': <filename>}."
        )

    remote_path = PurePosixPath(
        posixpath.join(str(SFTP_DIRECTORY), str(source_file))
    ).as_posix()

    context.log.info(f"Downloading file from SFTP: {remote_path}")

    time.sleep(120)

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
    deps=[dagster.AssetKey("fpo_supplier_allocation_local")],
)
def fpo_supplier_allocation_gzipped(
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """Convert downloaded Excel to gzipped CSV."""

    source_file = context.run.tags.get("fpo_supplier_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'fpo_supplier_source_file'."
        )

    fpo_supplier_alloc_local = _DOWNLOAD_DIR / source_file

    if not fpo_supplier_alloc_local.exists():
        raise dagster.Failure(
            f"No supplier allocation file found at {fpo_supplier_alloc_local}."
        )

    context.log.debug(f"Converting `{fpo_supplier_alloc_local}` to CSV")
    excel_df = pd.read_excel(
        fpo_supplier_alloc_local,
        sheet_name="Supplier Allocation",
        skiprows=5,
    )

    excel_df["Supplier YTG Allocation %"] = excel_df[
        "Supplier YTG Allocation %"
    ].astype("string")

    excel_df.columns = _utils.normalize_columns(excel_df.columns)

    excel_df_column_renamed = excel_df.rename(
        columns={
            "unique key": "unique_key",
            "item": "item",
            "full supplier name": "full_supplier_name",
            "full site name": "full_site_name",
            "incoterm": "incoterm",
            "country": "country",
            "supplier ytg allocation %": "supplier_ytg_allocation_percent",
            "month": "month",
            "year": "year",
        }
    )

    assert fpo_supplier_alloc_local is not None
    alloc_csv_path = fpo_supplier_alloc_local.with_suffix(
        division.COMPRESSED_CSV
    )
    excel_df_column_renamed.to_csv(
        alloc_csv_path, index=False, compression="gzip"
    )
    context.log.info(f"supplier allocation gziped file path {alloc_csv_path}")
    return alloc_csv_path


@dagster.asset(
    compute_kind=constants.S3,
    partitions_def=_PARTITIONS_DEF,
    deps=[dagster.AssetKey("fpo_supplier_allocation_gzipped")],
)
def copy_fpo_supplier_allocation_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """Copy gzipped file to S3."""

    source_file = context.run.tags.get("fpo_supplier_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'fpo_supplier_source_file'."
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
    deps=[copy_fpo_supplier_allocation_s3_bucket],
)
def load_fpo_supplier_allocation_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Ingest data in a Snowflake table (file already uploaded to S3)."""

    source_file = context.run.tags.get("fpo_supplier_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'fpo_supplier_source_file'."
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

        snowflake_client.copy_file_into_table(
            gz_name,
            cast(division.PartitionDef, partition_def),
            local_file_path=_DOWNLOAD_DIR / gz_name,
        )


@dagster.asset(
    deps=[load_fpo_supplier_allocation_snowflake_table],
    automation_condition=dagster.AutomationCondition.eager(),
)
def fpo_supplier_alloc_dbt_refresh_trigger(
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
