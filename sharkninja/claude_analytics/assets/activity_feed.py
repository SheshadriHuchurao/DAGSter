"""Dagster assets for the Claude Analytics Compliance Activity Feed pipeline.

Lands the raw Compliance Activity Feed (one VARIANT row per activity) into
Snowflake. User dormancy is derived downstream by taking MAX(created_at) per
actor and diffing against the user roster — see claude_analytics.md.
"""

import pathlib
from typing import cast

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants as common_constants

from .. import _api, _constants, _snowflake
from ..partitions import usage_report_partitions_def

_COLUMN_NAME = "activity_feed_data"


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=usage_report_partitions_def,
)
def claude_activity_feed_files(
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """Compliance Activity Feed JSON files for one UTC day from the Admin API."""
    report_date = context.partition_key
    api_key = cast(str, dagster.EnvVar("CLAUDE_ADMIN_API_KEY").get_value())

    output_dir = pathlib.Path(_constants.LOCAL_DIR_ACTIVITY_FEED) / report_date
    return _api.fetch_activity_feed(
        api_key=api_key,
        date=report_date,
        logger=context.log,
        output_dir=output_dir,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=usage_report_partitions_def,
    compute_kind=common_constants.S3,
    ins={"activity_feed_files": dagster.AssetIn("claude_activity_feed_files")},
)
def claude_activity_feed_in_s3(
    context: dagster.AssetExecutionContext,
    activity_feed_files: pathlib.Path,
    new_s3_resource: s3.S3Resource,
) -> str:
    """Claude Activity Feed JSON files uploaded to S3."""
    report_date = context.partition_key
    s3_client = new_s3_resource.get_client()
    bucket = cast(str, dagster.EnvVar("DAGSTER_AWS_BUCKET").get_value())
    s3_prefix = f"{_constants.S3_PREFIX_ACTIVITY_FEED}/{report_date}"

    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=f"{s3_prefix}/")
    for page in pages:
        for obj in page.get("Contents", []):
            s3_client.delete_object(Bucket=bucket, Key=obj["Key"])
    context.log.info("Cleared existing objects at %s", s3_prefix)

    for file in activity_feed_files.glob("*.json"):
        key = f"{s3_prefix}/{file.name}"
        s3_client.upload_file(str(file), bucket, key)
        context.log.info("Uploaded %s to s3://%s/%s", file, bucket, key)

    return s3_prefix


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=usage_report_partitions_def,
    compute_kind=common_constants.SNOWFLAKE,
    ins={
        "activity_feed_s3_prefix": dagster.AssetIn(
            "claude_activity_feed_in_s3"
        )
    },
)
def claude_activity_feed_snowflake_stage(
    context: dagster.AssetExecutionContext,
    activity_feed_s3_prefix: str,
    snowflake: SnowflakeResource,
) -> str:
    """Snowflake stage created for Claude Activity Feed data."""
    endpoint_root = activity_feed_s3_prefix.rsplit("/", 1)[0]
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_table(_constants.ACTIVITY_FEED_TABLE, _COLUMN_NAME)
        client.create_stage_from_env_vars(
            endpoint_root, _constants.ACTIVITY_FEED_STAGE
        )
    return _constants.ACTIVITY_FEED_STAGE


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=usage_report_partitions_def,
    compute_kind=common_constants.SNOWFLAKE,
    ins={
        "activity_feed_stage": dagster.AssetIn(
            "claude_activity_feed_snowflake_stage"
        )
    },
)
def claude_load_activity_feed_to_snowflake(
    context: dagster.AssetExecutionContext,
    activity_feed_stage: str,
    snowflake: SnowflakeResource,
) -> None:
    """Claude Activity Feed events loaded into Snowflake."""
    report_date = context.partition_key
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.delete_by_date(_constants.ACTIVITY_FEED_TABLE, report_date)
        client.copy_into_table(
            _constants.ACTIVITY_FEED_TABLE,
            activity_feed_stage,
            _COLUMN_NAME,
            report_date,
        )
    context.log.info("Loaded activity feed for %s into Snowflake", report_date)
