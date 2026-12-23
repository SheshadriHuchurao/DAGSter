"""In this module are voice call Dagster assets."""

import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_END_TIME: Final = "end_time"
_INCLUDED_FIELD_NAMES: Final = (
    _common.ENGAGEMENT_ID,
    "direction",
    "call_legs",
    "distributions",
    "types",
    "caller_number_type",
    "callee_number_type",
    "start_time",
    _END_TIME,
    "total_duration",
    "queues",
    "agents",
    "flows",
    "country_name",
    "recorded",
    "monitored",
    "inbox",
    "result",
    "calling_party",
    "charge",
    "rates",
)
# Omitted fields:
#
#   Customer PII:
#
#     "caller_number"
#     "callee_number"
#     "consumer_number"
#     "consumer_display_name"
#     "caller_id"
#
#  A field whose value is always the same:
#
#    "charge_type"

_VOICE_CALLS: Final = _common.define_data_set("voice_calls")


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(
    compute_kind=_common.ZOOM_API, partitions_def=_common.DAILY_PARTITIONS_DEF
)
def voice_calls_json(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Voice call logs in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/#tag/logs/GET/contact_center/voice_calls`.
    """
    # As of 2024-10-16, there is a bug in the voice call log endpoint.
    # The endpoint returns at most 10,000 records in a single result
    # set. Consequently, a day's records must be collected in multiple
    # result sets.
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/voice_calls",
        array_key="voice_calls",
        time_range=_zoom_api.TimeRange.for_day(context.partition_key),
    )
    client = _zoom_api.SerialClient(zoom_resource)
    return client.combine_smaller_result_sets(request)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def voice_calls_csv(
    voice_calls_json: list[dict[str, Any]],
) -> io.BytesIO:
    """Voice call logs in a compressed CSV format."""
    return utils.convert_to_csv(voice_calls_json, _INCLUDED_FIELD_NAMES)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def voice_calls_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    voice_calls_csv: io.BytesIO,
) -> None:
    """Voice call logs in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key, s3_resource, _VOICE_CALLS, voice_calls_csv
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[voice_calls_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def voice_calls_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Voice call logs in a Snowflake table."""
    _common.copy_into_table(context, s3_resource, snowflake, _VOICE_CALLS)


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[voice_calls_table],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def voice_calls_duplicates_removed(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """The Snowflake voice-call table having duplicate records removed.

    As of 2024-10-16, there is a second bug (or inconvenient intended
    behavior) in the voice call log endpoint. If an engagement spans two
    hours, the engagement is returned for both hours.
    """
    mapping = {"date_": context.partition_key}
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, _VOICE_CALLS, connection
        )
        snowflake_client.execute_domain_script(
            "remove_duplicate_voice_calls", mapping
        )
