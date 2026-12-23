"""In this module are operation log Dagster assets."""

import collections
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import _common

_ENDPOINT: Final = "/contact_center/reports/operation_logs"
_DATA_SET_NAME: Final = "operation_logs"
_OPERATION_LOG_ID: Final = "operation_log_id"
_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        ("time", None),
        ("operator", None),
        ("category", None),
        ("object_name", None),
        (_OPERATION_LOG_ID, None),
        ("action", None),
        ("operation_detail", None),
        ("agent_region_id", None),
        ("agent_region_name", None),
        ("team_id", None),
        ("team_name", None),
        ("object_id", None),
    ]
)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def operation_log_pipeline(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Pipes operation logs from the Zoom API into a Snowflake table.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/reports-v2-cx-analytics/get/contact_center/reports/operation_logs`.
    """
    request = _common.PipeRequest(
        context=context,
        zoom_resource=zoom_resource,
        s3_resource=s3_resource,
        snowflake=snowflake,
        endpoint=_ENDPOINT,
        array_key=_DATA_SET_NAME,
        data_set_name=_DATA_SET_NAME,
        attribute_names=_ATTRIBUTE_NAMES,
        primary_key=(_OPERATION_LOG_ID,),
        page_size=_constants.MaxPageSize.MEDIUM,
        # Unlike other endpoints, this one returns data for two days if the
        # start and end times are different. To avoid this, we set
        # `start_end_equal` to True.
        start_end_equal=True,
    )
    _common.pipe(request)
