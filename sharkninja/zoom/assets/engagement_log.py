"""In this module are engagement-log Dagster assets."""

import collections
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_DATA_SET_NAME: Final = "engagement_logs"
_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        ("engagement_id", None),
        ("direction", None),
        ("channels", None),
        (
            "enter_channel",
            [
                "channel",
                "channel_source",
            ],
        ),
        ("start_time", None),
        ("end_time", None),
        (
            "consumer",
            [
                "consumer_name",
                "consumer_email",
                "consumer_number",
            ],
        ),
        ("queues", None),
        ("users", None),
        ("teams", None),
        ("flows", None),
        ("events", None),
        ("caller_id", None),
        ("ani_from", None),
        ("dnis_to", None),
        ("duration", None),
        ("hold_count", None),
        ("hold_duration", None),
        ("warm_transfer_initiated_count", None),
        ("warm_transfer_completed_count", None),
        ("warm_transfer_duration", None),
        ("direct_transfer_count", None),
        ("transfer_initiated_count", None),
        ("transfer_completed_count", None),
        ("warm_conference_count", None),
        ("warm_conference_duration", None),
        ("conference_count", None),
        ("blocked", None),
        ("conference_duration", None),
        ("voicemail_count", None),
        ("dispositions", None),
        ("notes", None),
        ("transcript_url", None),
        ("survey_id", None),
    ]
)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def engagement_log_pipeline(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Pipes engagement log data from the Zoom API into a Snowflake table.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/reports-v2cx-analytics/get/contact_center/analytics
    /log/historical/engagement`.
    """
    request = _common.PipeRequest(
        context=context,
        zoom_resource=zoom_resource,
        s3_resource=s3_resource,
        snowflake=snowflake,
        endpoint="/contact_center/analytics/log/historical/engagement",
        array_key="engagement_logs",
        time_parameter_prefix=_common.END_TIME,
        data_set_name=_DATA_SET_NAME,
        attribute_names=_ATTRIBUTE_NAMES,
    )
    _common.pipe(request)
