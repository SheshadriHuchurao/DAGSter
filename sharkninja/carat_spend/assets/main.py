"""Module for carat_spend assets and DLT source definitions."""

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
from sharkninja.carat_spend._constants import BUCKET_URL, VENDOR_CONFIGS
from sharkninja.common import constants
from sharkninja.common.constants import SFTP_S3_BUCKET
from sharkninja.common.utils import rename_env_vars


def create_load_data_resource(
    files_resource: Any, config: Dict[str, Any]
) -> Any:
    """Helper function to capture loop variables and return a dlt resource."""

    @dlt.resource(
        name="carat_spend_source",
        write_disposition="replace",
    )
    def load_data(
        items: Iterator[FileItemDict] = files_resource,  # type: ignore[assignment]
    ) -> Iterator[TDataItem]:
        """This resource only yields data if the CSV file has rows."""
        header_row: int = int(config.get("header", 0))
        has_records = False
        file_processed = False

        for carat_file_obj in items:
            file_processed = True
            file_url: str = str(carat_file_obj.get("file_url", "<unknown>"))

            with carat_file_obj.open() as file:
                # Read as a whole dataframe to satisfy DLT's pipeline trace tracker,
                # but use modern engine specs to keep parsing extremely fast.
                carat_df = pd.read_csv(
                    file, header=header_row, engine="c", low_memory=True
                )

            # Fast vectorized operations to strip structural noise
            carat_df = carat_df.dropna(axis=1, how="all")
            carat_df.columns = pd.Index(
                [str(col).strip() for col in carat_df.columns]
            )
            carat_df = carat_df.loc[
                :, ~carat_df.columns.str.contains("^Unnamed:")
            ]

            if carat_df.empty or carat_df.dropna(how="all").empty:
                continue

            has_records = True

            # Flatten array to record dictionary directly (keeps trace metadata intact)
            records = carat_df.assign(_raw_filename=file_url).to_dict(
                orient="records"
            )

            yield from records

        if file_processed and not has_records:
            raise RuntimeError(
                "ABORTING RUN: Target file was opened successfully, but "
                "contained 0 valid rows of data. Verify file structure."
            )

    # Explicitly wrap using the dlt factory instead of the decorator
    resource_obj = dlt.resource(
        load_data,
        name="carat_spend_source",
        write_disposition="replace",
    )

    return resource_obj.apply_hints(table_name="carat_spend_export")


def _get_latest_s3_file_glob(
    prefix: str,
    file_glob_default: str,
    aws_access_key: str,
    aws_secret_key: str,
) -> str:
    """Helper function to fetch the latest matching S3 key and return its glob pattern."""

    all_s3_objects = get_objects(
        bucket=SFTP_S3_BUCKET,
        prefix=prefix,
        client=boto3.client(
            "s3",
            aws_access_key_id=aws_access_key,
            aws_secret_access_key=aws_secret_key,
        ),
    )

    valid_matches = [
        cast(Dict[str, Any], obj)
        for obj in all_s3_objects
        if fnmatch.fnmatch(
            (
                str(obj.get("Key", "")).rsplit("/", maxsplit=1)[-1]
                if "/" in str(obj.get("Key", ""))
                else str(obj.get("Key", ""))
            ),
            file_glob_default,
        )
    ]

    if valid_matches:
        farthest_key = str(
            max(valid_matches, key=lambda target: str(target.get("Key", "")))[
                "Key"
            ]
        )
        return farthest_key.replace(f"{prefix}/", "", 1)

    return "NON_EXISTENT_FALLBACK_PATTERN_SAFE_STOP"


@dlt.source
def carat_spend_source(
    target_file_key: Optional[str] = None,
) -> Any:
    """dlt Source for data loaded from the S3 bucket sftp-us-east-1"""
    # Defensive fallbacks for definition-time loading inside Dagster UI
    aws_access_key = EnvVar("DAGSTER_AWS_ACCESS_KEY_ID").get_value()
    aws_secret_key = EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY").get_value()

    # 2. Check if we are running in a definition-loading context (e.g., Dagster UI initialization)
    # If env vars are missing, we mock them to avoid DLT/Boto3 validation errors during init.

    is_definition_time = not aws_access_key or not aws_secret_key

    resolved_access_key = aws_access_key or "MOCK_KEY"
    resolved_secret_key = aws_secret_key or "MOCK_SECRET"

    east1_credentials = AwsCredentials(
        aws_access_key_id=resolved_access_key,
        aws_secret_access_key=resolved_secret_key,
    )

    carat_spend_configs: List[Dict[str, Any]] = [
        cfg for cfg in VENDOR_CONFIGS if cfg.get("vendor") == "carat_spend"
    ]

    for carat_config in carat_spend_configs:
        prefix: str = str(carat_config.get("prefix", ""))

        if target_file_key:
            file_glob_to_use: str = target_file_key.replace(
                f"{prefix}/", "", 1
            )
        elif is_definition_time:
            # Safely bypass S3 network calls during Dagster UI initialization/loading
            file_glob_to_use = str(carat_config.get("file_glob", ""))
        else:
            # Active runtime execution with valid production credentials

            file_glob_to_use = _get_latest_s3_file_glob(
                prefix=prefix,
                file_glob_default=str(carat_config.get("file_glob", "")),
                aws_access_key=resolved_access_key,
                aws_secret_key=resolved_secret_key,
            )

        full_bucket_path = f"{BUCKET_URL.rstrip('/')}/{prefix.lstrip('/')}"

        files = filesystem(
            bucket_url=full_bucket_path,
            file_glob=file_glob_to_use,
            credentials=east1_credentials,
        )

        yield create_load_data_resource(files, carat_config)


carat_spend_pipeline = dlt.pipeline(
    pipeline_name="carat_spend_pipeline",
    destination="snowflake",
    dataset_name="SFTP_US_EAST_1",
    progress="log",
)


@dlt_assets(
    dlt_source=carat_spend_source(),
    dlt_pipeline=carat_spend_pipeline,
    name="Carat_spend",
    group_name="Carat_spend",
)
def carat_spend_assets(
    context: AssetExecutionContext,
    carat_dlt_resource: DagsterDltResource,
) -> Generator[Any, None, None]:
    """Dagster asset for SFTP US East 1 data ingestion."""
    os.environ["DLT_NORMALIZE__PARALLELISM"] = "4"
    os.environ["DLT_LOAD__WORKERS"] = "4"
    os.environ["DLT_EXTRACT__NON_THREADED_EXTRACT"] = "True"

    # Injecting environment configurations for Snowflake timeouts directly to prevent drops
    os.environ["DESTINATION__SNOWFLAKE__CREDENTIALS__" "CONNECT_TIMEOUT"] = (
        "120"
    )
    os.environ["DESTINATION__SNOWFLAKE__CREDENTIALS__LOGIN_TIMEOUT"] = "120"
    os.environ["DESTINATION__SNOWFLAKE__CREDENTIALS__NETWORK_TIMEOUT"] = "300"

    rename_env_vars(env_var_mapping=constants.DLT_ENV_VAR_MAPPING)

    dagster_tags = dict(context.run.tags)
    explicit_s3_target = dagster_tags.get("s3_key")

    if not explicit_s3_target:
        context.log.info(
            "No explicit S3 key provided via run tags. "
            "Scanning bucket for the latest matching file."
        )
    else:
        context.log.info(
            f"DLT Pipeline processing explicit S3 target file from run tags: {explicit_s3_target}"
        )

    try:
        # Re-evaluate the source completely fresh with the runtime parameters
        fresh_dynamic_source = carat_spend_source(
            target_file_key=explicit_s3_target
        )

        execution_results = carat_dlt_resource.run(
            context=context,
            dlt_pipeline=carat_spend_pipeline,
            dlt_source=fresh_dynamic_source,
            dataset_name="SFTP_US_EAST_1",
        )

        yield from execution_results
    except (PipelineStepFailed, RuntimeError) as pipeline_err:
        context.log.error(
            f"Execution safely interrupted or Aborted: {str(pipeline_err)}"
        )
        raise
