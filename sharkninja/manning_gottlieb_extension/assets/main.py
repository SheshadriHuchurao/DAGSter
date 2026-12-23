"""Module for manning_gottlieb_extension assets and DLT source definitions."""

import fnmatch
import os
from typing import Any, Dict, Generator, Iterator, List, Optional, cast

import boto3
import dlt
import pandas as pd
from dagster_aws.s3.sensor import get_objects
from dagster_dlt import DagsterDltResource, dlt_assets
from dlt.common.storages.fsspec_filesystem import FileItemDict
from dlt.common.typing import TDataItem
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.sources.credentials import AwsCredentials
from dlt.sources.filesystem import filesystem

from dagster import AssetExecutionContext, EnvVar
from sharkninja.common import constants
from sharkninja.common.constants import SFTP_S3_BUCKET
from sharkninja.common.utils import rename_env_vars
from sharkninja.manning_gottlieb_extension._constants import (
    BUCKET_URL,
    VENDOR_CONFIGS,
)


def create_load_data_resource(
    files_resource: Any, config: Dict[str, Any]
) -> Any:
    """Helper function to capture loop variables and return a dlt resource."""

    @dlt.resource(
        name="manning_gottlieb_resource",
        write_disposition="replace",
    )
    def load_data(
        items: Iterator[FileItemDict] = files_resource,  # type: ignore[assignment]
    ) -> Iterator[TDataItem]:
        """This resource only yields data if the Excel file has rows."""
        sheet_name: str = str(config.get("sheet_name", ""))
        header: int = int(config.get("header", 0))

        has_records = False
        file_processed = False

        for east2_file_obj in items:
            file_processed = True
            file_url: str = str(east2_file_obj.get("file_url", "<unknown>"))

            with east2_file_obj.open() as file:
                excel_file = pd.ExcelFile(file)
                available_sheets: List[str] = excel_file.sheet_names

                target_sheet: str = (
                    sheet_name
                    if sheet_name in available_sheets
                    else available_sheets[0]
                )

                east2_df = pd.read_excel(
                    excel_file, sheet_name=target_sheet, header=header
                )

                if east2_df.empty or east2_df.dropna(how="all").empty:
                    continue

                has_records = True
                yield east2_df.assign(_raw_filename=file_url).to_dict(
                    orient="records"
                )

        if file_processed and not has_records:
            raise RuntimeError(
                f"ABORTING RUN: Target file was opened successfully, but configured sheet "
                f"'{sheet_name}' (or fallback sheet) contained 0 valid rows of data. "
                f"Verify file structure."
            )

    # pylint: disable=no-member
    return load_data().apply_hints(table_name="MANNING_GOTTLIEB_EXTENSION")


@dlt.source
def manning_gottlieb_extension_source(
    target_file_key: Optional[str] = None,
) -> Any:
    """dlt Source for data loaded from the S3 bucket sftp-us-east-1"""
    matching_files: List[Dict[str, Any]] = []

    aws_access_key = EnvVar("DAGSTER_AWS_ACCESS_KEY_ID").get_value()
    aws_secret_key = EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY").get_value()

    if not isinstance(aws_access_key, str) or not isinstance(
        aws_secret_key, str
    ):
        raise ValueError("AWS credentials must be strings")

    east2_credentials = AwsCredentials(
        aws_access_key_id=aws_access_key,
        aws_secret_access_key=aws_secret_key,
    )

    manning_gottlieb_configs: List[Dict[str, Any]] = [
        config
        for config in VENDOR_CONFIGS
        if config.get("vendor") == "manning_gottlieb"
    ]

    for east2_config in manning_gottlieb_configs:
        prefix: str = str(east2_config.get("prefix", ""))

        if target_file_key:
            file_glob_to_use: str = target_file_key.replace(
                f"{prefix}/", "", 1
            )
        else:
            s3_client = boto3.client(
                "s3",
                aws_access_key_id=aws_access_key,
                aws_secret_access_key=aws_secret_key,
            )
            all_keys = get_objects(
                bucket=SFTP_S3_BUCKET, prefix=prefix, client=s3_client
            )

            file_glob_to_use = str(east2_config.get("file_glob", ""))
            matching_files = cast(
                List[Dict[str, Any]],
                [
                    obj
                    for obj in all_keys
                    if fnmatch.fnmatch(
                        str(obj.get("Key", "")).rsplit("/", maxsplit=1)[-1],
                        file_glob_to_use,
                    )
                ],
            )

        if matching_files:
            latest_file = max(
                matching_files, key=lambda x: str(x.get("Key", ""))
            )
            latest_key: str = str(latest_file["Key"])
            file_glob_to_use = latest_key.replace(f"{prefix}/", "", 1)
        elif not target_file_key:
            file_glob_to_use = "NON_EXISTENT_FALLBACK_PATTERN_SAFE_STOP"

        full_bucket_path = f"{BUCKET_URL.rstrip('/')}/{prefix.lstrip('/')}"

        files = filesystem(
            bucket_url=full_bucket_path,
            file_glob=file_glob_to_use,
            credentials=east2_credentials,
        )

        yield create_load_data_resource(files, east2_config)


manning_gottlieb_extension_pipeline = dlt.pipeline(
    pipeline_name="manning_gottlieb_extension_pipeline",
    destination="snowflake",
    dataset_name="SFTP_US_EAST_1",
    progress="log",
)


@dlt_assets(
    dlt_source=manning_gottlieb_extension_source(target_file_key=None),
    dlt_pipeline=manning_gottlieb_extension_pipeline,
    name="manning_gottlieb_extension",
    group_name="manning_gottlieb_extension",
)
def manning_gottlieb_extension_assets(
    context: AssetExecutionContext,
    sftp_2_dlt_resource: DagsterDltResource,
) -> Generator[Any, None, None]:
    """Dagster asset for SFTP US East 1 data ingestion."""
    os.environ["DLT_NORMALIZE__PARALLELISM"] = "1"
    os.environ["DLT_LOAD__WORKERS"] = "1"
    os.environ["DLT_EXTRACT__NON_THREADED_EXTRACT"] = "True"

    rename_env_vars(env_var_mapping=constants.DLT_ENV_VAR_MAPPING)

    run_tags: Dict[str, str] = context.run_tags
    s3_key_from_sensor: Optional[str] = run_tags.get("s3_key")

    if s3_key_from_sensor:
        context.log.info(
            f"DLT Pipeline processing explicit S3 target file: {s3_key_from_sensor}"
        )
    else:
        context.log.warning(
            "No explicit S3 key tag found from sensor context. Falling back to default behavior."
        )

    try:
        dynamic_source = manning_gottlieb_extension_source(
            target_file_key=s3_key_from_sensor
        )

        results = sftp_2_dlt_resource.run(
            context=context,
            dlt_pipeline=manning_gottlieb_extension_pipeline,
            dlt_source=dynamic_source,
            dataset_name="SFTP_US_EAST_1",
        )

        yield from results
    except (PipelineStepFailed, RuntimeError) as exc:
        context.log.error(
            f"Execution safely interrupted or Aborted: {str(exc)}"
        )
        raise
