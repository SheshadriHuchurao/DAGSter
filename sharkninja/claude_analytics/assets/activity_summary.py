"""Dagster assets for the Claude Analytics activity summary pipeline."""

import pathlib
from typing import cast

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants as common_constants

from .. import _api, _constants, _snowflake
from ..partitions import daily_partitions_def

_COLUMN_NAME = "summary_data"


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=daily_partitions_def,
)
def claude_activity_summary_files(
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """Activity summary JSON file downloaded from the Claude Analytics API."""
    report_date = context.partition_key
    api_key = cast(str, dagster.EnvVar("CLAUDE_USAGE_API_KEY").get_value())

    output_dir = (
        pathlib.Path(_constants.LOCAL_DIR_ACTIVITY_SUMMARY) / report_date
    )
    return _api.fetch_activity_summary(
        api_key=api_key,
        date=report_date,
        logger=context.log,
        output_dir=output_dir,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=daily_partitions_def,
    compute_kind=common_constants.S3,
)
def claude_activity_summary_in_s3(  # pylint: disable=redefined-outer-name
    context: dagster.AssetExecutionContext,
    claude_activity_summary_files: pathlib.Path,
    new_s3_resource: s3.S3Resource,
) -> str:
    """Claude activity summary JSON files uploaded to S3."""
    report_date = context.partition_key
    s3_client = new_s3_resource.get_client()
    bucket = cast(str, dagster.EnvVar("DAGSTER_AWS_BUCKET").get_value())
    s3_prefix = f"{_constants.S3_PREFIX_ACTIVITY_SUMMARY}/{report_date}"

    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=f"{s3_prefix}/")
    for page in pages:
        for obj in page.get("Contents", []):
            s3_client.delete_object(Bucket=bucket, Key=obj["Key"])
    context.log.info("Cleared existing objects at %s", s3_prefix)

    for file in claude_activity_summary_files.glob("*.json"):
        key = f"{s3_prefix}/{file.name}"
        s3_client.upload_file(str(file), bucket, key)
        context.log.info("Uploaded %s to s3://%s/%s", file, bucket, key)

    return s3_prefix


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=daily_partitions_def,
    compute_kind=common_constants.SNOWFLAKE,
)
def claude_activity_summary_snowflake_stage(  # pylint: disable=redefined-outer-name
    context: dagster.AssetExecutionContext,
    claude_activity_summary_in_s3: str,
    snowflake: SnowflakeResource,
) -> str:
    """Snowflake stage created for Claude activity summary data."""
    endpoint_root = claude_activity_summary_in_s3.rsplit("/", 1)[0]
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_table(_constants.ACTIVITY_SUMMARY_TABLE, _COLUMN_NAME)
        client.create_stage_from_env_vars(
            endpoint_root,
            _constants.ACTIVITY_SUMMARY_STAGE,
        )
    return _constants.ACTIVITY_SUMMARY_STAGE


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=daily_partitions_def,
    compute_kind=common_constants.SNOWFLAKE,
)
def claude_load_activity_summary_to_snowflake(  # pylint: disable=redefined-outer-name
    context: dagster.AssetExecutionContext,
    claude_activity_summary_snowflake_stage: str,
    snowflake: SnowflakeResource,
) -> None:
    """Claude activity summary data loaded into Snowflake."""
    report_date = context.partition_key
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.delete_by_date(_constants.ACTIVITY_SUMMARY_TABLE, report_date)
        client.copy_into_table(
            _constants.ACTIVITY_SUMMARY_TABLE,
            claude_activity_summary_snowflake_stage,
            _COLUMN_NAME,
            report_date,
        )
    context.log.info(
        "Loaded activity summary for %s into Snowflake", report_date
    )
