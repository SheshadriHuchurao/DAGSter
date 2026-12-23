"""In this module are variable-log Dagster assets."""

import datetime
import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils, utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_VARIABLE_LOG_ID: Final = "variable_log_id"
_INCLUDED_FIELD_NAMES: Final = (
    _VARIABLE_LOG_ID,
    _common.ENGAGEMENT_ID,
    "flow_id",
    "flow_name",
    "widget_name",
    "variable_name",
    "variable_value",
    "group_type",
    "data_type",
    "created_at",
)
_VARIABLE_LOGS: Final = _common.define_data_set("variable_logs")


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(
    compute_kind=_common.ZOOM_API, partitions_def=_common.DAILY_PARTITIONS_DEF
)
def variable_logs_json(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Variable logs in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/variables/GET/contact_center/variable_logs`.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/variable_logs",
        array_key="variable_logs",
        time_range=_zoom_api.TimeRange.for_day(context.partition_key),
    )
    client = _zoom_api.SerialClient(zoom_resource)
    result_set = client.combine_smaller_result_sets(
        request, datetime.timedelta(minutes=5)
    )
    # Remove duplicates.
    filtered = []
    log_ids = set()
    for log in result_set:
        log_id = log[_VARIABLE_LOG_ID]
        if log_id not in log_ids:
            filtered.append(log)
            log_ids.add(log_id)
    return filtered


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def variable_logs_csv(
    variable_logs_json: list[dict[str, Any]],
) -> io.BytesIO:
    """Variable logs in a compressed CSV format."""
    return utils.convert_to_csv(variable_logs_json, _INCLUDED_FIELD_NAMES)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def variable_logs_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    variable_logs_csv: io.BytesIO,
) -> None:
    """Variable logs in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key, s3_resource, _VARIABLE_LOGS, variable_logs_csv
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[variable_logs_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def variable_logs_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Variable logs in a Snowflake table."""
    partition_utils.copy_partitions_into_table(
        context, s3_resource, snowflake, _VARIABLE_LOGS
    )
