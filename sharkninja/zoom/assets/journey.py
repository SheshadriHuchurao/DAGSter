"""In this module are journey Dagster assets."""

import collections
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_ENDPOINT: Final = "/contact_center/analytics/log/historical/journey"
_ARRAY_KEY: Final = "journeys"
_DATA_SET_NAME: Final = "journeys"
_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        ("global_engagement_id", None),
        ("direction", None),
        ("channels", None),
        ("ani_from", None),
        ("dnis_to", None),
        ("start_time", None),
        (
            "consumer",
            [
                "consumer_number",
            ],
        ),
        ("queues", None),
        ("users", None),
        ("teams", None),
        ("call_queues", None),
        ("zoom_phone_users", None),
        ("shared_line_groups", None),
        ("auto_receptionists", None),
        ("common_areas", None),
        ("zoom_rooms", None),
        ("inter_ops", None),
    ]
)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def journey_pipeline(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Pipes journey data from the Zoom API into a Snowflake table.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/reports-v2cx-analytics/get/contact_center/analytics
    /log/historical/journey`.
    """
    request = _common.PipeRequest(
        context=context,
        zoom_resource=zoom_resource,
        s3_resource=s3_resource,
        snowflake=snowflake,
        endpoint=_ENDPOINT,
        array_key=_ARRAY_KEY,
        data_set_name=_DATA_SET_NAME,
        attribute_names=_ATTRIBUTE_NAMES,
    )
    _common.pipe(request)
