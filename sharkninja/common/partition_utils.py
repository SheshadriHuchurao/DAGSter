"""Utilities for data-set partition operations."""

import datetime
import io
from typing import Union

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import division
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import timestamp_utils, utils


def build_partition_def(
    data_set_def: division.PartitionedDataSetDef,
    partition_key: str,
) -> division.PartitionDef:
    """Builds a partition definition.

    Args:
        data_set_def: The partitioned data set definition.
        partition_key: The Dagster partition key. This can be either a daily
            key (e.g., `"2024-10-05"`) or an hourly key (e.g.,
            `"2024-10-05-15:00"`).

    Returns:
        The partition definition represented by `partition_key`.
    """
    if ":" in partition_key:
        timestamp = timestamp_utils.hourly_partition_key_to_datetime(
            partition_key
        )
        return division.HourlyPartitionDef(
            data_set_def=data_set_def, timestamp=timestamp
        )
    date = datetime.date.fromisoformat(partition_key)
    return division.DailyPartitionDef(data_set_def=data_set_def, date=date)


def build_partition_defs(
    data_set_def: division.PartitionedDataSetDef,
    context: Union[dagster.AssetExecutionContext, dagster.OpExecutionContext],
) -> list[division.PartitionDef]:
    """Builds partition definitions."""
    return [
        build_partition_def(data_set_def, key)
        for key in context.partition_keys
    ]


def upload_to_s3(
    partition_key: str,
    s3_resource: s3.S3Resource,
    data_set_def: division.PartitionedDataSetDef,
    file_like_object: io.BytesIO,
    bucket: str | None = None,
) -> None:
    """Uploads a partition to an S3 bucket."""
    partition_def = build_partition_def(data_set_def, partition_key)
    if bucket is None:
        utils.upload_to_s3(s3_resource, partition_def, file_like_object)
    else:
        utils.upload_to_s3(
            s3_resource, partition_def, file_like_object, bucket
        )


def copy_partitions_into_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake_resource: dagster_snowflake.SnowflakeResource,
    data_set_def: division.PartitionedDataSetDef,
) -> None:
    """Copies partitions from an S3 bucket into a Snowflake table."""
    _put_partitions_into_table(
        context,
        s3_resource,
        snowflake_resource,
        data_set_def,
        "copy_partitions_into_table",
    )


def merge_partitions_into_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake_resource: dagster_snowflake.SnowflakeResource,
    data_set_def: division.PartitionedDataSetDef,
) -> None:
    """Merges partitions from an S3 bucket into a Snowflake table."""
    _put_partitions_into_table(
        context,
        s3_resource,
        snowflake_resource,
        data_set_def,
        "merge_partitions_into_table",
    )


def _put_partitions_into_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake_resource: dagster_snowflake.SnowflakeResource,
    data_set_def: division.PartitionedDataSetDef,
    method_name: str,
) -> None:
    partition_defs = build_partition_defs(data_set_def, context)
    with snowflake_resource.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, data_set_def, connection
        )
        snowflake_client.create_table_declare_schema()
        method = getattr(snowflake_client, method_name)
        method(partition_defs)
