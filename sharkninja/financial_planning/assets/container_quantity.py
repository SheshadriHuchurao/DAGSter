"""This module contains Container Quantity data ingestion assets."""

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
    "container_quantity",
)

_FILE_NAME_TEMPLATE: Final = string.Template(
    "America Landed Cost Assumptions.xlsx"
)
_PARTITIONS_DEF: Final = dagster.DailyPartitionsDefinition(
    # Setting `end_offset=1` allows the file having the current date in its name
    start_date="2025-10-01",
    end_offset=1,
)

SFTP_DIRECTORY: Final = pathlib.Path("/Finance_FP&O_for_Data_Team")

_DOWNLOAD_DIR: Final = pathlib.Path(".")
_FILE_PREFIX: Final = "America Landed Cost Assumption"


S3_ROOT = DATA_SET_DEF.path.as_posix() + "/"
_S3_DIR = DATA_SET_DEF.path.as_posix() + "/"


@dagster.asset(
    compute_kind=constants.SFTP,
    partitions_def=_PARTITIONS_DEF,
)
def container_quantity_local(
    context: dagster.AssetExecutionContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> None:
    """A raw Container Quantity file on the local file system."""

    source_file = context.run.tags.get("container_qty_source_file")  # type: ignore[attr-defined]
    if source_file is None:
        raise dagster.Failure(
            "Missing required run tag 'container_qty_source_file'. "
            "This asset must be launched by the sensor that "
            "sets tags={'container_qty_source_file': <filename>}."
        )

    remote_path = PurePosixPath(
        posixpath.join(str(SFTP_DIRECTORY), str(source_file))
    ).as_posix()

    context.log.info(
        f"Downloading Container Quantity file from SFTP: {remote_path}"
    )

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
    deps=[dagster.AssetKey("container_quantity_local")],
)
def container_quantity_gzipped(
    context: dagster.AssetExecutionContext,
) -> None:
    """Container Quantity zipped file"""

    source_file = context.run.tags.get("container_qty_source_file")  # type: ignore[attr-defined]
    if source_file is None:
        raise dagster.Failure(
            "Missing required run tag 'container_qty_source_file'."
        )

    container_quantity_local_path = _DOWNLOAD_DIR / source_file

    if (
        not container_quantity_local_path
        or not container_quantity_local_path.exists()
    ):
        context.log.info(
            "No Container Quantity file found. Skipping conversion."
        )
        return

    context.log.debug(
        f"Converting Container Quantity `{container_quantity_local_path}` to CSV"
    )
    excel_df = pd.read_excel(
        container_quantity_local_path,
        sheet_name="Container Qty",
        skiprows=3,
    )

    excel_df = _utils.drop_first_blank_column(excel_df)
    excel_df.columns = _utils.normalize_columns(excel_df.columns)

    excel_df_column_renamed = excel_df.rename(
        columns={
            "sku": "sku",
            "type": "type",
            "data source": "data_source",
            "last updated": "last_updated",
            "container quantity": "container_quantity",
            "month": "month",
            "year": "year",
        }
    )

    assert container_quantity_local_path is not None
    container_quantity_csv_path = container_quantity_local_path.with_suffix(
        division.COMPRESSED_CSV
    )
    excel_df_column_renamed.to_csv(
        container_quantity_csv_path, index=False, compression="gzip"
    )

    context.log.info(
        f"Container Quantity gziped file path {container_quantity_csv_path}"
    )


@dagster.asset(
    compute_kind=constants.S3,
    partitions_def=_PARTITIONS_DEF,
    deps=[dagster.AssetKey("container_quantity_gzipped")],
)
def copy_container_quantity_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """Copy Container Quantity zipped file to S3."""

    source_file = context.run.tags.get("container_qty_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'container_qty_source_file'."
        )

    local_excel_path = _DOWNLOAD_DIR / source_file
    container_quantity_gzipped_path = local_excel_path.with_suffix(
        division.COMPRESSED_CSV
    )

    if not container_quantity_gzipped_path.exists():
        raise FileNotFoundError(
            f"Expected gzipped CSV not found: {container_quantity_gzipped_path}"
        )

    s3_key = posixpath.join(_S3_DIR, container_quantity_gzipped_path.name)
    s3_dir_path = SimpleNamespace(path=s3_key)

    utils.upload_file_to_s3(
        s3_resource,
        cast("division.FileDef", s3_dir_path),
        cast(pathlib.Path, container_quantity_gzipped_path),
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_PARTITIONS_DEF,
    deps=[copy_container_quantity_s3_bucket],
)
def load_container_quantity_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Ingest Container Quantity data in a Snowflake table (file already uploaded to S3)."""

    source_file = context.run.tags.get("container_qty_source_file")  # type: ignore[attr-defined]
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'container_qty_source_file'."
        )

    gz_name = (
        (_DOWNLOAD_DIR / source_file).with_suffix(division.COMPRESSED_CSV).name
    )

    object.__setattr__(
        DATA_SET_DEF, "path", PurePosixPath(DATA_SET_DEF.path.as_posix())
    )

    partition_def = SimpleNamespace(path_relative_to_data_set=gz_name)

    partition_def = cast("division.PartitionDef", partition_def)  # type: ignore[assignment]

    context.log.info(f"DATA_SET_DEF: {DATA_SET_DEF}")

    context.log.info(f"partition_def : {partition_def}")
    with snowflake.get_connection() as connection:

        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, DATA_SET_DEF, connection
        )

        context.log.info(f"snowflake connection {connection}")
        context.log.info(f"file name: {gz_name}")

        snowflake_client.copy_file_into_table(
            gz_name,
            cast(division.PartitionDef, partition_def),
            local_file_path=_DOWNLOAD_DIR / gz_name,
        )


@dagster.asset(
    deps=[load_container_quantity_snowflake_table],
    automation_condition=dagster.AutomationCondition.eager(),
)
def container_quantity_dbt_refresh_trigger(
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
