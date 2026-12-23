"""In this module are flow performance Dagster assets."""

import collections
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_DATA_SET_NAME: Final = "flow_performance"
_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        ("flow_id", None),
        ("flow_name", None),
        ("flow_version", None),
        ("flow_enter_time", None),
        ("flow_exit_time", None),
        ("enter_channel", None),
        ("enter_channel_source", None),
        ("entry_point", None),
        ("engagement_id", None),
        ("flow_offered_count", None),
        ("flow_upgraded_count", None),
        # The Zoom API documentation has a typo. Rather than
        # "offerred_to_queue_count", the Zoom API returns
        # "offered_to_queue_count". Notice the single "r" in "offered".
        ("offered_to_queue_count", None),
        ("handled_by_queue_count", None),
        ("handled_by_first_offered_queue_count", None),
        ("offered_to_agent_count", None),
        ("handled_by_agent_count", None),
        ("handled_by_first_offered_agent_count", None),
        ("flow_duration", None),
        ("first_widget_duration", None),
        ("first_offered_queue_duration", None),
        ("duration_to_first_handled_queue", None),
        ("duration_to_first_offered_agent", None),
        ("duration_to_first_handled_agent", None),
    ]
)
_PRIMARY_KEY: Final = (
    "engagement_id",
    "flow_id",
    "flow_enter_time",
    "flow_exit_time",
)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def flow_performance_pipeline(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Pipes flow performance data from the Zoom API into a Snowflake table.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/reports-v2cx-analytics/get/contact_center/analytics
    /dataset/historical/flow_performance`.
    """
    request = _common.PipeRequest(
        context=context,
        zoom_resource=zoom_resource,
        s3_resource=s3_resource,
        snowflake=snowflake,
        endpoint="/contact_center/analytics/dataset/historical/flow_performance",
        array_key="flows",
        time_parameter_prefix=_common.EXIT_TIME,
        data_set_name=_DATA_SET_NAME,
        attribute_names=_ATTRIBUTE_NAMES,
        primary_key=_PRIMARY_KEY,
    )
    _common.pipe(request)
