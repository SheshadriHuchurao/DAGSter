"""In this module are agent status Dagster assets."""

import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils, utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_INCLUDED_FIELD_NAMES: Final = (
    "user_id",
    "display_name",
    "status_id",
    "occupied_queue_id",
    "occupied_queue_name",
    "occupied_engagement_id",
    "status_name",
    "sub_status_id",
    "sub_status_name",
    "start_time",
    "end_time",
    "duration",
)
# As of 2024-11-15, the Zoom agent-status history endpoint also
# returns the field named "occupied_engagements". The field
# "occupied_engagements" is not in the Zoom API documentation, and this
# field only contains data which is in documented fields. Hence it is
# omitted.

_AGENT_STATUSES: Final = _common.define_data_set("agent_statuses")

# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(
    compute_kind=_common.ZOOM_API, partitions_def=_common.DAILY_PARTITIONS_DEF
)
def agent_statuses_json(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Agent statuses in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/reports/GET/contact_center/analytics/agents/status_history`.
    """
    # For the date 2024-10-16, a bug in the Zoom API is manifest. The
    # Zoom API declares that more records exist than the Zoom API
    # actually returns. Fetching the data in hourly rather than daily
    # batches seems to circumvent the bug.
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/analytics/agents/status_history",
        array_key="statuses",
        time_range=_zoom_api.TimeRange.for_day(context.partition_key),
    )
    client = _zoom_api.SerialClient(zoom_resource)
    return client.combine_smaller_result_sets(request)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def agent_statuses_csv(
    agent_statuses_json: list[dict[str, Any]],
) -> io.BytesIO:
    """Agent statuses in a compressed CSV format."""
    return utils.convert_to_csv(agent_statuses_json, _INCLUDED_FIELD_NAMES)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def agent_statuses_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    agent_statuses_csv: io.BytesIO,
) -> None:
    """Agent statuses in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key, s3_resource, _AGENT_STATUSES, agent_statuses_csv
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[agent_statuses_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def agent_statuses_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Agent statuses in a Snowflake table."""
    _common.copy_into_table(context, s3_resource, snowflake, _AGENT_STATUSES)
