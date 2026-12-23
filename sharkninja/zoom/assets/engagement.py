"""In this module are engagement Dagster assets."""

import io
import string
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils, utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_START_TIME: Final = "start_time"
_INCLUDED_FIELD_NAMES: Final = (
    _START_TIME,
    "end_time",
    "duration",
    _common.ENGAGEMENT_ID,
    _common.CHANNELS,
    "direction",
    "flows",
    "queues",
    "agents",
    "queue_wait_type",
    "talk_duration",
    "flow_duration",
    "waiting_duration",
    "handling_duration",
    "wrap_up_duration",
    "voice_mail",
    "dispositions",
    "notes",
    "transcript_url",
    "survey_id",
)
# Omitted fields:
#
#   Customer PII:
#
#     "consumers"
#
#   Deprecated:
#
#     "channel_types"
#     "events"

_ENGAGEMENTS: Final = _common.define_data_set("engagements")
_ENDPOINT_TEMPLATE: Final = string.Template(
    "/contact_center/engagements/${identifier}"
)


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def engagement_ids(
    engagement_reports_consolidated: list[dict[str, Any]],
) -> list[str]:
    """Engagement IDs."""
    return [e[_common.ENGAGEMENT_ID] for e in engagement_reports_consolidated]


@dagster.asset(
    compute_kind=_common.ZOOM_API, partitions_def=_common.DAILY_PARTITIONS_DEF
)
def engagements_json(
    zoom_resource: _zoom_api.Resource,
    engagement_ids: list[str],
) -> list[dict[str, Any]]:
    """Engagements in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/engagements/GET/contact_center/engagements/{engagementId}`.
    """
    client = _zoom_api.ParallelClient(
        zoom_resource, _ENDPOINT_TEMPLATE, _common.ENGAGEMENT_ID
    )
    engagement_list = client.get_specific_entity_info(engagement_ids)
    for engagement in engagement_list:
        # Inexplicably, some engagements are returned with a missing
        # `start_time`.
        if engagement.get(_START_TIME) is None:
            engagement_id = engagement.get(_common.ENGAGEMENT_ID)
            raise RuntimeError(
                f"Engagement {engagement_id} is missing its `start_time`."
            )
    return engagement_list


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def engagements_csv(engagements_json: list[dict[str, Any]]) -> io.BytesIO:
    """Engagements in a compressed CSV format."""
    return utils.convert_to_csv(engagements_json, _INCLUDED_FIELD_NAMES)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def engagements_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    engagements_csv: io.BytesIO,
) -> None:
    """Engagement reports in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key, s3_resource, _ENGAGEMENTS, engagements_csv
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[engagements_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def engagements_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Engagements in a Snowflake table."""
    _common.merge(context, s3_resource, snowflake, _ENGAGEMENTS)
