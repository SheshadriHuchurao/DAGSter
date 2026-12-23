"""Module for omd assets and DLT source definitions."""

import fnmatch
import os
from typing import Any, Dict, Generator, Iterator, List, Optional, cast

import boto3
import dlt
import pandas as pd
from dagster_aws.s3.sensor import get_objects
from dagster_dlt import DagsterDltResource, dlt_assets
from dlt.common.schema import typing as dlt_schema_typing
from dlt.common.storages.fsspec_filesystem import FileItemDict
from dlt.common.typing import TDataItem
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.sources.credentials import AwsCredentials
from dlt.sources.filesystem import filesystem

from dagster import AssetExecutionContext, EnvVar
from sharkninja.common import constants
from sharkninja.common.constants import SFTP_S3_BUCKET
from sharkninja.common.utils import rename_env_vars
from sharkninja.omd._constants import BUCKET_URL, VENDOR_CONFIGS


def create_load_data_resource(
    files_resource: Any, config: Dict[str, Any]
) -> Any:
    """Helper function to capture loop variables and return a dlt resource."""

    @dlt.resource(
        name="omd_source",
        write_disposition="replace",
    )
    def load_data(
        items: Iterator[FileItemDict] = files_resource,  # type: ignore[assignment]
    ) -> Iterator[TDataItem]:
        """This resource only yields data if the CSV file has rows."""
        header_row: int = int(config.get("header", 0))
        has_records = False
        file_processed = False

        for omd_file_obj in items:
            file_processed = True
            file_url: str = str(omd_file_obj.get("file_url", "<unknown>"))

            with omd_file_obj.open() as file:
                # Read as a whole dataframe to satisfy DLT's pipeline trace tracker,
                # but use modern engine specs to keep parsing extremely fast.
                omd_df = pd.read_csv(
                    file, header=header_row, engine="c", low_memory=True
                )

            # Drop only pandas' auto-named blank columns, not empty-but-named ones
            omd_df.columns = pd.Index(
                [str(col).strip() for col in omd_df.columns]
            )
            omd_df = omd_df.loc[
                :, ~omd_df.columns.str.match(r"^Unnamed:\s*\d+$")
            ]

            if omd_df.empty or omd_df.dropna(how="all").empty:
                continue

            has_records = True

            # dlt can't infer a type for an all-null column, so hint it as text
            # below. Skip columns already typed in a prior load, so a column
            # that's just temporarily empty doesn't have its real type overwritten.
            known_columns = set(
                dlt.current.source_schema()
                .tables.get("omd_export", {})
                .get("columns", {})
            )
            empty_columns = [
                col
                for col in omd_df.columns[omd_df.isna().all()]
                if col not in known_columns
            ]

            # Flatten array to record dictionary directly (keeps trace metadata intact)
            records = omd_df.assign(_raw_filename=file_url).to_dict(
                orient="records"
            )

            if empty_columns and records:
                column_hints: Dict[str, dlt_schema_typing.TColumnSchema] = {
                    col: {"data_type": "text", "nullable": True}
                    for col in empty_columns
                }
                records[0] = dlt.mark.with_hints(
                    records[0], dlt.mark.make_hints(columns=column_hints)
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
        name="omd_source",
        write_disposition="replace",
    )

    return resource_obj.apply_hints(table_name="omd_export")


def _get_latest_s3_file_glob(
    prefix: str,
    file_glob_default: str,
    aws_access_key: str,
    aws_secret_key: str,
) -> str:
    """Helper function to fetch the latest matching S3 key and return its glob pattern."""
    s3_session = boto3.Session(
        aws_access_key_id=aws_access_key,
        aws_secret_access_key=aws_secret_key,
    )
    s3_client = s3_session.client("s3")

    all_s3_objects = get_objects(
        bucket=SFTP_S3_BUCKET,
        prefix=prefix,
        client=s3_client,
    )

    valid_matches: List[Dict[str, Any]] = []
    for raw_obj in all_s3_objects:
        obj_dict = cast(Dict[str, Any], raw_obj)
        object_key = str(obj_dict.get("Key", ""))
        filename = object_key.rsplit("/", maxsplit=1)[-1]

        if fnmatch.fnmatch(filename, file_glob_default):
            valid_matches.append(obj_dict)

    if not valid_matches:
        return "NON_EXISTENT_FALLBACK_PATTERN_SAFE_STOP"

    latest_object = max(
        valid_matches, key=lambda entry: str(entry.get("Key", ""))
    )
    latest_key = str(latest_object.get("Key", ""))

    if latest_key.startswith(f"{prefix}/"):
        return latest_key[len(prefix) + 1 :]
    return latest_key


@dlt.source
def omd_source(
    target_file_key: Optional[str] = None,
) -> Any:
    """dlt Source for data loaded from the S3 bucket sftp-us-east-1"""
    # Defensive fallbacks for definition-time loading inside Dagster UI
    aws_access_key = EnvVar("DAGSTER_AWS_ACCESS_KEY_ID").get_value()
    aws_secret_key = EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY").get_value()

    # Check if we are running in a definition-loading context (e.g., Dagster UI initialization)
    # If env vars are missing, we mock them to avoid DLT/Boto3 validation errors during init.
    is_definition_time = not aws_access_key or not aws_secret_key

    resolved_access_key = aws_access_key or "MOCK_KEY"
    resolved_secret_key = aws_secret_key or "MOCK_SECRET"

    east1_credentials = AwsCredentials(
        aws_access_key_id=resolved_access_key,
        aws_secret_access_key=resolved_secret_key,
    )

    omd_configs: List[Dict[str, Any]] = [
        cfg for cfg in VENDOR_CONFIGS if cfg.get("vendor") == "omd"
    ]

    for omd_config in omd_configs:
        prefix: str = str(omd_config.get("prefix", ""))

        if target_file_key:
            file_glob_to_use: str = target_file_key.replace(
                f"{prefix}/", "", 1
            )
        elif is_definition_time:
            # Safely bypass S3 network calls during Dagster UI initialization/loading
            file_glob_to_use = str(omd_config.get("file_glob", ""))
        else:
            # Active runtime execution with valid production credentials
            file_glob_to_use = _get_latest_s3_file_glob(
                prefix=prefix,
                file_glob_default=str(omd_config.get("file_glob", "")),
                aws_access_key=resolved_access_key,
                aws_secret_key=resolved_secret_key,
            )

        full_bucket_path = f"{BUCKET_URL.rstrip('/')}/{prefix.lstrip('/')}"

        files = filesystem(
            bucket_url=full_bucket_path,
            file_glob=file_glob_to_use,
            credentials=east1_credentials,
        )

        yield create_load_data_resource(files, omd_config)


omd_pipeline = dlt.pipeline(
    pipeline_name="omd_pipeline",
    destination="snowflake",
    dataset_name="SFTP_US_EAST_1",
    progress="log",
)


@dlt_assets(
    dlt_source=omd_source(),
    dlt_pipeline=omd_pipeline,
    name="omd",
    group_name="omd",
)
def omd_assets(
    context: AssetExecutionContext,
    omd_dlt_resource: DagsterDltResource,
) -> Generator[Any, None, None]:
    """Dagster asset for SFTP US East 1 data ingestion."""
    env_configurations = {
        "DLT_NORMALIZE__PARALLELISM": "4",
        "DLT_LOAD__WORKERS": "4",
        "DESTINATION__SNOWFLAKE__CREDENTIALS__CONNECT_TIMEOUT": "120",
        "DESTINATION__SNOWFLAKE__CREDENTIALS__LOGIN_TIMEOUT": "120",
        "DESTINATION__SNOWFLAKE__CREDENTIALS__NETWORK_TIMEOUT": "300",
    }
    for env_key, env_val in env_configurations.items():
        os.environ[env_key] = env_val

    rename_env_vars(env_var_mapping=constants.DLT_ENV_VAR_MAPPING)

    active_run_tags = context.run.tags
    explicit_s3_target = active_run_tags.get("s3_key")

    if explicit_s3_target:
        context.log.info(
            f"DLT Pipeline processing explicit S3 target file from run tags: {explicit_s3_target}"
        )
    else:
        context.log.info(
            "No explicit S3 key provided via run tags. "
            "Scanning bucket for the latest matching file."
        )

    try:
        # Re-evaluate the source completely fresh with the runtime parameters
        fresh_dynamic_source = omd_source(target_file_key=explicit_s3_target)

        execution_results = omd_dlt_resource.run(
            context=context,
            dlt_pipeline=omd_pipeline,
            dlt_source=fresh_dynamic_source,
            dataset_name="SFTP_US_EAST_1",
        )

        yield from execution_results
    except (PipelineStepFailed, RuntimeError) as pipeline_err:
        context.log.error(
            f"Execution safely interrupted or Aborted: {str(pipeline_err)}"
        )
        raise
