"""In this module are queue performance Dagster assets."""

import collections
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_ENDPOINT: Final = (
    "/contact_center/analytics/dataset/historical/queue_performance"
)
_ARRAY_KEY: Final = "queues"
_DATA_SET_NAME: Final = "queue_performance"
_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        ("engagement_id", None),
        ("enter_time", None),
        ("exit_time", None),
        ("queue_id", None),
        ("queue_name", None),
        ("enter_channel", None),
        ("enter_channel_source", None),
        ("origin_method", None),
        ("direction", None),
        ("queue_offered_count", None),
        ("abandoned_count", None),
        ("short_abandons_count", None),
        ("long_abandons_count", None),
        ("overflow_count", None),
        ("inbound_handled_count", None),
        ("in_queue_wait_duration", None),
        ("abandon_duration", None),
        ("speed_of_answer_duration", None),
        ("inbound_handle_duration", None),
        ("inbound_conversation_duration", None),
        ("inbound_wrap_up_duration", None),
        ("outbound_count", None),
        ("outbound_handled_count", None),
        ("outbound_connected_count", None),
        ("outbound_dial_duration", None),
        ("outbound_handle_duration", None),
        ("outbound_conversation_duration", None),
        ("outbound_wrap_up_duration", None),
        ("callback_registered_count", None),
        ("callback_abandoned_count", None),
        ("callback_canceled_count", None),
        ("callback_timeout_count", None),
        ("callback_handled_count", None),
        ("callback_wait_duration", None),
        ("callback_pending_duration", None),
        ("callback_handle_duration", None),
        ("callback_conversation_duration", None),
        ("callback_wrap_up_duration", None),
        ("handle_count", None),
        ("hold_count", None),
        ("warm_transfer_initiated_count", None),
        ("warm_transfer_completed_count", None),
        ("direct_transfer_count", None),
        ("transfer_initiated_count", None),
        ("transfer_completed_count", None),
        ("warm_conference_count", None),
        ("conference_count", None),
        ("auto_close_disconnect_count", None),
        ("handle_duration", None),
        ("conversation_duration", None),
        ("wrap_up_duration", None),
        ("hold_duration", None),
        ("conference_duration", None),
        ("warm_transfer_duration", None),
        ("warm_conference_duration", None),
    ]
)
_PRIMARY_KEY: Final = (
    "engagement_id",
    "queue_id",
    "enter_time",
    "exit_time",
)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def queue_performance_pipeline(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Pipes queue performance data from the Zoom API into a Snowflake table.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/reports-v2cx-analytics/get/contact_center/analytics
    /dataset/historical/queue_performance`.
    """
    request = _common.PipeRequest(
        context=context,
        zoom_resource=zoom_resource,
        s3_resource=s3_resource,
        snowflake=snowflake,
        endpoint=_ENDPOINT,
        array_key=_ARRAY_KEY,
        time_parameter_prefix=_common.EXIT_TIME,
        data_set_name=_DATA_SET_NAME,
        attribute_names=_ATTRIBUTE_NAMES,
        primary_key=_PRIMARY_KEY,
    )
    _common.pipe(request)
