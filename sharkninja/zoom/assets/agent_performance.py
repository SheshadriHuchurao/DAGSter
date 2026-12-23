"""In this module are agent performance Dagster assets."""

import collections
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_DATA_SET_NAME: Final = "agent_performance"
_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        ("engagement_id", None),
        ("start_time", None),
        ("end_time", None),
        ("direction", None),
        ("user_id", None),
        ("user_name", None),
        ("channel", None),
        ("channel_source", None),
        ("queue_id", None),
        ("queue_name", None),
        ("team_id", None),
        ("team_name", None),
        ("handled_count", None),
        ("handle_duration", None),
        ("direct_transfer_count", None),
        ("warm_transfer_initiated_count", None),
        ("warm_transfer_completed_count", None),
        ("transfer_initiated_count", None),
        ("transfer_completed_count", None),
        ("warm_conference_count", None),
        ("agent_offered_count", None),
        ("agent_refused_count", None),
        ("agent_missed_count", None),
        ("ring_disconnect_count", None),
        ("agent_declined_count", None),
        ("agent_message_sent_count", None),
        ("hold_count", None),
        ("conversation_duration", None),
        # In the documentation is the attribute "perview_duration". Also in the
        # documentation is the attribute "warm_conference_duraton". For
        # 2026-02-05, the API does not return "warm_conference_duraton"; it
        # returns "warm_conference_duration". The API returns neither
        # "perview_duration" nor "preview_duration". Thus it is _assumed_ that
        # this documentation misspelling is also corrected in the API's
        # responses.
        ("preview_duration", None),
        ("conference_duration", None),
        ("conference_count", None),
        ("hold_duration", None),
        ("wrap_up_duration", None),
        ("inbound_handled_count", None),
        ("outbound_handle_duration", None),
        ("warm_conference_duration", None),
        ("warm_transfer_duration", None),
        ("ring_duration", None),
        ("agent_first_response_duration", None),
        ("dial_duration", None),
        ("inbound_conversation_duration", None),
        ("inbound_handle_duration", None),
        ("outbound_handled_count", None),
        ("outbound_conversation_duration", None),
    ]
)
_PRIMARY_KEY: Final = ("engagement_id", "user_id", "start_time", "end_time")


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def agent_performance_pipeline(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Pipes agent performance data from the Zoom API into a Snowflake table.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/reports-v2cx-analytics/get/contact_center/analytics
    /dataset/historical/agent_performance`.
    """
    request = _common.PipeRequest(
        context=context,
        zoom_resource=zoom_resource,
        s3_resource=s3_resource,
        snowflake=snowflake,
        endpoint="/contact_center/analytics/dataset/historical/agent_performance",
        array_key="users",
        time_parameter_prefix=_common.END_TIME,
        data_set_name=_DATA_SET_NAME,
        attribute_names=_ATTRIBUTE_NAMES,
        primary_key=_PRIMARY_KEY,
    )
    _common.pipe(request)
