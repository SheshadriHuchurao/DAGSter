"""In this module are agent time sheet Dagster assets."""

import csv
import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils, utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_DELETED: Final = "deleted"
_USER_ID: Final = "user_id"
_DISPLAY_NAME: Final = "display_name"
_ONLINE_DURATION: Final = "online_duration"
_FIELD_NAMES: Final = (
    _USER_ID,
    _DISPLAY_NAME,
    "ready_duration",
    "ready_percentage",
    "not_ready_duration",
    "not_ready_percentage",
    "occupied_duration",
    "occupied_percentage",
    _ONLINE_DURATION,
    "offline_duration",
    "inbound_average_voice_call_talking_duration",
    "average_video_call_talking_duration",
    "average_wrap_up_duration",
    "start_time_interval",
    "end_time_interval",
    "total_outbound_voice_call",
    "total_outbound_voice_call_duration",
    "total_inbound_voice_call",
    "total_inbound_voice_call_duration",
)
_TIME_SHEETS: Final = _common.define_data_set("time_sheets")


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(
    compute_kind=_common.ZOOM_API, partitions_def=_common.DAILY_PARTITIONS_DEF
)
def time_sheets_json(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Agent time sheets in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/reports/GET/contact_center/analytics/agents/time_sheets`.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/analytics/agents/time_sheets",
        array_key="agents",
        time_range=_zoom_api.TimeRange.for_day(context.partition_key),
        additional_query_arguments={"interval": "1_day"},
    )
    client = _zoom_api.SerialClient(zoom_resource)
    full_set = client.get_result_set(request)
    filtered_set = []
    for sheet in full_set:
        display_name = sheet[_DISPLAY_NAME].lower()
        if _USER_ID not in sheet:
            assert _DELETED in display_name
            continue
        if sheet[_ONLINE_DURATION] == 0 and len(sheet.keys()) <= 7:
            # Omit essentially empty records.
            continue
        filtered_set.append(sheet)
    return filtered_set


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def time_sheets_csv(
    time_sheets_json: list[dict[str, Any]],
) -> io.BytesIO:
    """Agent time sheets in a compressed CSV format."""
    text_stream = io.StringIO()
    writer = csv.DictWriter(text_stream, _FIELD_NAMES)
    writer.writeheader()
    writer.writerows(time_sheets_json)
    return utils.convert_to_byte_stream(text_stream)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def time_sheets_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    time_sheets_csv: io.BytesIO,
) -> None:
    """Agent time sheets in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key, s3_resource, _TIME_SHEETS, time_sheets_csv
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[time_sheets_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def time_sheets_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Time sheets in a Snowflake table."""
    _common.copy_into_table(context, s3_resource, snowflake, _TIME_SHEETS)
