"""In this module are engagement-event Dagster assets."""

import io
import string
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils, utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common, survey

_ENDPOINT_TEMPLATE: Final = string.Template(
    "/contact_center/engagements/${identifier}/events"
)
_EVENTS: Final = "events"
_INCLUDED_FIELD_NAMES: Final = (
    _common.ENGAGEMENT_ID,
    _EVENTS,
)
_ENGAGEMENT_EVENTS: Final = _common.define_data_set("engagement_events")


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def voice_and_video_engagement_ids(
    engagement_reports_consolidated: list[dict[str, Any]],
) -> list[str]:
    """Voice and video engagement IDs."""
    ids = []
    for engagement in engagement_reports_consolidated:
        channels = engagement[_common.CHANNELS]
        for channel_dict in channels:
            channel = channel_dict[_common.CHANNEL]
            if channel in _common.SYNCHRONOUS_CHANNELS:
                ids.append(engagement[_common.ENGAGEMENT_ID])
                # Add the engagement ID to the list only once.
                break
    return ids


@dagster.asset(
    compute_kind=_common.ZOOM_API,
    partitions_def=_common.DAILY_PARTITIONS_DEF,
    # The asset `engagement_events_json` depends upon
    # `survey_api_responses` only because of the Zoom API rate limit.
    # The two assets cannot be materialized simultaneously.
    deps=[survey.survey_api_responses],
)
def engagement_events_json(
    zoom_resource: _zoom_api.Resource,
    voice_and_video_engagement_ids: list[str],
) -> list[dict[str, Any]]:
    """Engagement events in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/engagements/GET/contact_center/engagements/{engagementId}/events`.
    """
    client = _zoom_api.ParallelClient(
        zoom_resource, _ENDPOINT_TEMPLATE, _common.ENGAGEMENT_ID
    )
    return client.get_specific_entity_info(voice_and_video_engagement_ids)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def engagement_events_csv(
    engagement_events_json: list[dict[str, Any]],
) -> io.BytesIO:
    """Engagement events in a compressed CSV format."""
    filtered = []
    for record in engagement_events_json:
        if _EVENTS in record:
            filtered.append(record)
    return utils.convert_to_csv(filtered, _INCLUDED_FIELD_NAMES)


@dagster.asset(
    compute_kind=constants.S3, partitions_def=_common.DAILY_PARTITIONS_DEF
)
def engagement_events_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    engagement_events_csv: io.BytesIO,
) -> None:
    """Engagement events in a compressed CSV format in an S3 bucket."""
    partition_utils.upload_to_s3(
        context.partition_key,
        s3_resource,
        _ENGAGEMENT_EVENTS,
        engagement_events_csv,
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[engagement_events_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def engagement_events_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Engagement events in a Snowflake table."""
    _common.merge(context, s3_resource, snowflake, _ENGAGEMENT_EVENTS)
