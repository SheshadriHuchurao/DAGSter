"""Dagster assets for the Claude Analytics cost report pipeline."""

import pathlib
from typing import cast

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants as common_constants

from .. import _api, _constants, _snowflake
from ..partitions import usage_report_partitions_def

_COLUMN_NAME = "cost_report_data"


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=usage_report_partitions_def,
)
def claude_cost_report_files(
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """USD cost report JSON files downloaded from the Anthropic Admin API."""
    report_date = context.partition_key
    api_key = cast(str, dagster.EnvVar("CLAUDE_ADMIN_API_KEY").get_value())

    output_dir = pathlib.Path(_constants.LOCAL_DIR_COST_REPORT) / report_date
    return _api.fetch_cost_report(
        api_key=api_key,
        date=report_date,
        logger=context.log,
        output_dir=output_dir,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=usage_report_partitions_def,
    compute_kind=common_constants.S3,
    ins={"cost_report_files": dagster.AssetIn("claude_cost_report_files")},
)
def claude_cost_report_in_s3(
    context: dagster.AssetExecutionContext,
    cost_report_files: pathlib.Path,
    new_s3_resource: s3.S3Resource,
) -> str:
    """Claude cost report JSON files uploaded to S3."""
    report_date = context.partition_key
    s3_client = new_s3_resource.get_client()
    bucket = cast(str, dagster.EnvVar("DAGSTER_AWS_BUCKET").get_value())
    s3_prefix = f"{_constants.S3_PREFIX_COST_REPORT}/{report_date}"

    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=f"{s3_prefix}/")
    for page in pages:
        for obj in page.get("Contents", []):
            s3_client.delete_object(Bucket=bucket, Key=obj["Key"])
    context.log.info("Cleared existing objects at %s", s3_prefix)

    for file in cost_report_files.glob("*.json"):
        key = f"{s3_prefix}/{file.name}"
        s3_client.upload_file(str(file), bucket, key)
        context.log.info("Uploaded %s to s3://%s/%s", file, bucket, key)

    return s3_prefix


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=usage_report_partitions_def,
    compute_kind=common_constants.SNOWFLAKE,
    ins={"cost_report_s3_prefix": dagster.AssetIn("claude_cost_report_in_s3")},
)
def claude_cost_report_snowflake_stage(
    context: dagster.AssetExecutionContext,
    cost_report_s3_prefix: str,
    snowflake: SnowflakeResource,
) -> str:
    """Snowflake stage created for Claude cost report data."""
    endpoint_root = cost_report_s3_prefix.rsplit("/", 1)[0]
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_table(_constants.COST_REPORT_TABLE, _COLUMN_NAME)
        client.create_stage_from_env_vars(
            endpoint_root, _constants.COST_REPORT_STAGE
        )
    return _constants.COST_REPORT_STAGE


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=usage_report_partitions_def,
    compute_kind=common_constants.SNOWFLAKE,
    ins={
        "cost_report_stage": dagster.AssetIn(
            "claude_cost_report_snowflake_stage"
        )
    },
)
def claude_load_cost_report_to_snowflake(
    context: dagster.AssetExecutionContext,
    cost_report_stage: str,
    snowflake: SnowflakeResource,
) -> None:
    """Claude cost report data loaded into Snowflake."""
    report_date = context.partition_key
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.delete_by_date(_constants.COST_REPORT_TABLE, report_date)
        client.copy_into_table(
            _constants.COST_REPORT_TABLE,
            cost_report_stage,
            _COLUMN_NAME,
            report_date,
        )
    context.log.info("Loaded cost report for %s into Snowflake", report_date)
