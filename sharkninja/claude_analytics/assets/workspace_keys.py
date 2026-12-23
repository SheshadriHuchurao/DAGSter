"""Dagster assets for the Claude Analytics workspace keys reference pipeline."""

import pathlib
from datetime import date
from typing import cast

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants as common_constants

from .. import _api, _constants, _snowflake

_COLUMN_NAME = "workspace_key_data"


@dagster.asset(
    group_name=_constants.GROUP_NAME,
)
def claude_workspace_keys_files(
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """Current-state snapshot of all org workspace keys from the Anthropic Admin API."""
    snapshot_date = date.today().strftime(_constants.DATE_FORMAT)
    api_key = cast(str, dagster.EnvVar("CLAUDE_ADMIN_API_KEY").get_value())

    output_dir = (
        pathlib.Path(_constants.LOCAL_DIR_WORKSPACE_KEYS) / snapshot_date
    )
    return _api.fetch_workspace_keys(
        api_key=api_key,
        logger=context.log,
        output_dir=output_dir,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.S3,
    ins={
        "workspace_keys_files": dagster.AssetIn("claude_workspace_keys_files")
    },
)
def claude_workspace_keys_in_s3(
    context: dagster.AssetExecutionContext,
    workspace_keys_files: pathlib.Path,
    new_s3_resource: s3.S3Resource,
) -> str:
    """Workspace keys JSON snapshot uploaded to S3."""
    # .name is the date written by claude_workspace_keys_files; avoids a second date.today() call
    snapshot_date = workspace_keys_files.name
    s3_client = new_s3_resource.get_client()
    bucket = cast(str, dagster.EnvVar("DAGSTER_AWS_BUCKET").get_value())
    s3_prefix = f"{_constants.S3_PREFIX_WORKSPACE_KEYS}/{snapshot_date}"

    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=f"{s3_prefix}/")
    for page in pages:
        for obj in page.get("Contents", []):
            s3_client.delete_object(Bucket=bucket, Key=obj["Key"])
    context.log.info("Cleared existing objects at %s", s3_prefix)

    for file in workspace_keys_files.glob("*.json"):
        key = f"{s3_prefix}/{file.name}"
        s3_client.upload_file(str(file), bucket, key)
        context.log.info("Uploaded %s to s3://%s/%s", file, bucket, key)

    return s3_prefix


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    ins={
        "workspace_keys_s3_prefix": dagster.AssetIn(
            "claude_workspace_keys_in_s3"
        )
    },
)
def claude_workspace_keys_snowflake_stage(
    context: dagster.AssetExecutionContext,
    workspace_keys_s3_prefix: str,
    snowflake: SnowflakeResource,
) -> str:
    """Snowflake stage created for workspace keys reference data."""
    endpoint_root = workspace_keys_s3_prefix.rsplit("/", 1)[0]
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_table(_constants.WORKSPACE_KEYS_TABLE, _COLUMN_NAME)
        conn.cursor().execute(
            f"COMMENT ON TABLE {_constants.WORKSPACE_KEYS_TABLE} IS "
            f"'Point-in-time snapshot of org API keys, truncated and reloaded daily. "
            f"_report_date is the snapshot date — the Anthropic endpoint returns the "
            f"current key list with no date parameter, not historical data.'"
        )
        client.create_stage_from_env_vars(
            endpoint_root, _constants.WORKSPACE_KEYS_STAGE
        )
    return _constants.WORKSPACE_KEYS_STAGE


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    ins={
        "workspace_keys_stage": dagster.AssetIn(
            "claude_workspace_keys_snowflake_stage"
        ),
        "workspace_keys_s3_prefix": dagster.AssetIn(
            "claude_workspace_keys_in_s3"
        ),
    },
)
def claude_load_workspace_keys_to_snowflake(
    context: dagster.AssetExecutionContext,
    workspace_keys_stage: str,
    workspace_keys_s3_prefix: str,
    snowflake: SnowflakeResource,
) -> None:
    """Workspace keys reference snapshot loaded into Snowflake."""
    # extract the run date from the S3 prefix rather than calling date.today() again
    snapshot_date = workspace_keys_s3_prefix.rsplit("/", 1)[-1]
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.truncate_table(_constants.WORKSPACE_KEYS_TABLE)
        client.copy_into_table(
            _constants.WORKSPACE_KEYS_TABLE,
            workspace_keys_stage,
            _COLUMN_NAME,
            snapshot_date,
        )
    context.log.info(
        "Loaded workspace keys snapshot for %s into Snowflake", snapshot_date
    )
