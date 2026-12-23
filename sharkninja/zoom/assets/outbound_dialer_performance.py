"""In this module are outbound dialer performance Dagster assets."""

import collections
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_ENDPOINT: Final = (
    "/contact_center/analytics/dataset/historical/outbound_dialer_performance"
)
_ARRAY_KEY: Final = "engagements"
_DATA_SET_NAME: Final = "outbound_dialer_performance"
_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        ("engagement_id", None),
        ("start_time", None),
        ("end_time", None),
        (
            "campaign",
            [
                "campaign_id",
                "campaign_name",
            ],
        ),
        (
            "contact_list",
            [
                "contact_list_id",
                "contact_list_name",
            ],
        ),
        (
            "contact",
            [
                "contact_id",
                "contact_name",
            ],
        ),
        ("dialer_method", None),
        ("dnc_flag", None),
        ("caller_id_number", None),
        ("consumer_number", None),
        ("calls_answered_count", None),
        ("calls_failed_count", None),
        ("calls_with_amd_count", None),
        ("calls_blocked_count", None),
        ("contacts_connected_count", None),
        ("dnc_count", None),
        ("engagement_duration", None),
        ("response_duration", None),
        ("calls_skipped_count", None),
    ]
)
_PRIMARY_KEY: Final = (_common.ENGAGEMENT_ID,)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def outbound_dialer_performance_pipeline(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Pipes outbound dialer performance data from the Zoom API into a
    Snowflake table.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/reports-v2cx-analytics/get/contact_center/analytics
    /dataset/historical/outbound_dialer_performance`.
    """
    request = _common.PipeRequest(
        context=context,
        zoom_resource=zoom_resource,
        s3_resource=s3_resource,
        snowflake=snowflake,
        endpoint=_ENDPOINT,
        array_key=_ARRAY_KEY,
        time_parameter_prefix=_common.END_TIME,
        data_set_name=_DATA_SET_NAME,
        attribute_names=_ATTRIBUTE_NAMES,
        # For 2025-08-05, the API endpoint returns duplicate records. Hence
        # duplicate-record filtering is done (by specifying the primary key).
        primary_key=_PRIMARY_KEY,
    )
    _common.pipe(request)
