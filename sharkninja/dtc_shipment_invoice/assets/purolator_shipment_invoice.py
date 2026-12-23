"""This module contains Purolator Shipment & Invoices data ingestion assets."""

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
from sharkninja.common import constants, division, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.dtc_shipment_invoice import _constants

DATA_SET_DEF: Final = division.PartitionedDataSetDef(
    _constants.DTC_SHIPMENT_INVOICE,
    "purolator_shipment_invoice",
)

_FILE_NAME_TEMPLATE: Final = string.Template("INCSV.csv")
_PARTITIONS_DEF: Final = dagster.DailyPartitionsDefinition(
    # Setting `end_offset=1` allows the file having the current date in its name
    start_date="2025-10-01",
    end_offset=1,
)

SFTP_DIRECTORY: Final = pathlib.Path("/SN_Purolator")

_DOWNLOAD_DIR: Final = pathlib.Path(".")
_FILE_PREFIX: Final = "INVCSV"


S3_ROOT = DATA_SET_DEF.path.as_posix() + "/"
_S3_DIR = DATA_SET_DEF.path.as_posix() + "/"


@dagster.asset(
    compute_kind=constants.SFTP,
    partitions_def=_PARTITIONS_DEF,
)
def purolator_shipment_invoice_local(
    context: dagster.AssetExecutionContext,
    dtc_shipment_invoice_sftp_resource: sftp.Resource,
) -> None:
    """A raw Purolator Shipment & Invoices file on the local file system."""

    run = context.run  # type: ignore[attr-defined]
    source_file = run.tags.get("purolator_invoice_source_file")
    if source_file is None:
        raise dagster.Failure(
            "Missing required run tag 'purolator_invoice_source_file'. "
            "This asset must be launched by the sensor that "
            "sets tags={'purolator_invoice_source_file': <filename>}."
        )

    remote_path = PurePosixPath(
        posixpath.join(str(SFTP_DIRECTORY), str(source_file))
    ).as_posix()

    context.log.info(
        f"Downloading Purolator Shipment & Invoices file from SFTP: {remote_path}"
    )

    utils.download_file_from_sftp(
        context=context,
        sftp_file_path=pathlib.Path(remote_path),
        sftp_resource=dtc_shipment_invoice_sftp_resource,
        download_dir=_DOWNLOAD_DIR,
    )

    context.log.info(
        f"Downloaded '{source_file}' to local dir: {_DOWNLOAD_DIR}"
    )


@dagster.asset(
    partitions_def=_PARTITIONS_DEF,
    deps=[dagster.AssetKey("purolator_shipment_invoice_local")],
)
def purolator_shipment_invoice_gzipped(
    context: dagster.AssetExecutionContext,
) -> None:
    """Purolator Shipment & Invoices zipped file"""

    run = context.run  # type: ignore[attr-defined]
    source_file = run.tags.get("purolator_invoice_source_file")
    if source_file is None:
        raise dagster.Failure(
            "Missing required run tag 'purolator_invoice_source_file'."
        )

    purolator_shipment_invoice_local_path = _DOWNLOAD_DIR / source_file

    if (
        not purolator_shipment_invoice_local_path
        or not purolator_shipment_invoice_local_path.exists()
    ):
        context.log.info(
            "No Purolator Shipment & Invoices file found. Skipping conversion."
        )
        return

    context.log.debug(
        f"Converting Purolator Shipment & Invoices `{purolator_shipment_invoice_local_path}` to CSV"
    )
    df = pd.read_csv(
        purolator_shipment_invoice_local_path,
        sep=",",
        engine="python",
        quotechar='"',
        encoding="utf-8-sig",
    )

    df.columns = (
        df.columns.astype(str)
        .str.strip()
        .str.replace(" ", "_")
        .str.replace("-", "_")
        .str.replace("%", "percent")
        .str.replace(r"[^\w]", "", regex=True)
        .str.lower()
    )

    assert purolator_shipment_invoice_local_path is not None
    purolator_shipment_invoice_csv_path = (
        purolator_shipment_invoice_local_path.with_suffix(
            division.COMPRESSED_CSV
        )
    )
    df.to_csv(
        purolator_shipment_invoice_csv_path, index=False, compression="gzip"
    )

    context.log.info(
        f"Purolator Shipment & Invoices gziped file path {purolator_shipment_invoice_csv_path}"
    )


@dagster.asset(
    compute_kind=constants.S3,
    partitions_def=_PARTITIONS_DEF,
    deps=[dagster.AssetKey("purolator_shipment_invoice_gzipped")],
)
def copy_purolator_shipment_invoice_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """Copy Purolator Shipment & Invoices zipped file to S3."""

    run = context.run  # type: ignore[attr-defined]
    source_file = run.tags.get("purolator_invoice_source_file")
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'purolator_invoice_source_file'."
        )

    local_excel_path = _DOWNLOAD_DIR / source_file
    purolator_shipment_invoice_gzipped_path = local_excel_path.with_suffix(
        division.COMPRESSED_CSV
    )

    if not purolator_shipment_invoice_gzipped_path.exists():
        raise FileNotFoundError(
            f"Expected gzipped CSV not found: {purolator_shipment_invoice_gzipped_path}"
        )

    s3_key = posixpath.join(
        _S3_DIR, purolator_shipment_invoice_gzipped_path.name
    )
    s3_dir_path = SimpleNamespace(path=s3_key)

    utils.upload_file_to_s3(
        s3_resource,
        cast("division.FileDef", s3_dir_path),
        cast(pathlib.Path, purolator_shipment_invoice_gzipped_path),
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_PARTITIONS_DEF,
    deps=[copy_purolator_shipment_invoice_s3_bucket],
)
def load_purolator_shipment_invoice_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Ingest Purolator Shipment & Invoices data in a
    Snowflake table (file already uploaded to S3)."""

    run = context.run  # type: ignore[attr-defined]
    source_file = run.tags.get("purolator_invoice_source_file")
    if not source_file:
        raise dagster.Failure(
            "Missing required run tag 'purolator_invoice_source_file'."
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
        # context.log.info(f"s3_dir_path: {s3_dir_path}")
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, DATA_SET_DEF, connection
        )

        snowflake_client.create_table_declare_schema()

        context.log.info(f"snowflake connection {connection}")
        snowflake_client.copy_file_into_table(
            _constants.PUROLATOR_SHIPMENT_INVOICE,
            cast(division.PartitionDef, partition_def),
        )
