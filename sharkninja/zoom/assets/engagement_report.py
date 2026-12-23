"""In this module are engagement-report Dagster assets."""

import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils, utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_CHANNELS = (
    *_common.SYNCHRONOUS_CHANNELS,
    "messaging",
    "email",
)
_ENGAGEMENT_REPORTS: Final = _common.define_data_set("engagement_reports")
_INCLUDED_FIELD_NAMES: Final = (
    _common.ENGAGEMENT_ID,
    _common.CHANNELS,
    "direction",
    "consumer_id",
    "start_time",
    "results",
    "total_duration",
    "ivr_duration",
    "waiting_duration",
    "talking_duration",
    "hold_duration",
    "wrap_up_duration",
    "disposition_id",
    "disposition_name",
    "flows",
    "queues",
    "agents",
    "total_flow_duration",
    "queue_wait_type",
    "last_widget_name",
    "agent_first_message_speed",
    "dialed_numbers",
    "callback_waiting_duration",
    "callback_pending_duration",
    "handling_duration",
    "ring_duration",
    "required_skills",
    "optional_skills",
    "agent_skills",
)
# Omitted fields:
#
#   Customer PII:
#
#     "consumer_number"
#     "consumer_name"


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(
    compute_kind=_common.ZOOM_API, partitions_def=_common.DAILY_PARTITIONS_DEF
)
def engagement_reports_json(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Engagement reports in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/reports/GET/contact_center/analytics/historical/details/metrics`.
    """
    client = _zoom_api.SerialClient(zoom_resource)
    result_set = []
    for channel in _CHANNELS:
        context.log.debug(f"Channel: {channel}")
        if context.partition_key == "2026-03-18" and channel == "messaging":
            # This is a hack to deal with a Zoom bug. On 2026-03-18, the number
            # of messaging engagements exceeds an undocumented result-set cap.
            # That result-set cap may eventually be removed, in which event,
            # this hack can be removed.
            context.log.warning(
                "Skipping channel 'messaging' for partition '2026-03-18' "
                "due to a Zoom bug."
            )
            continue
        request = _zoom_api.ResultSetRequest(
            endpoint="/contact_center/analytics/historical/details/metrics",
            array_key="details",
            time_range=_zoom_api.TimeRange.for_day(context.partition_key),
            additional_query_arguments={"channel": channel},
        )
        channel_result_set = client.get_result_set(request)
        result_set.extend(channel_result_set)
    return result_set


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def engagement_reports_consolidated(
    context: dagster.AssetExecutionContext,
    engagement_reports_json: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """One report for each engagement.

    From the Zoom API endpoint "List historical detail reports",
    engagements are batched by channel; the endpoint requires the
    parameter `channel`. Some engagements have two channels (voice and
    video), so these engagements are returned twice--once for each
    channel. This function consolidates the reports for such
    engagements.
    """
    indexed_engagement_ids: dict[str, int] = {}
    consolidated: list[dict[str, Any]] = []
    for _, report in enumerate(engagement_reports_json):
        engagement_id = report[_common.ENGAGEMENT_ID]
        if engagement_id in indexed_engagement_ids:
            context.log.debug(
                f"The engagement {engagement_id} has more than one raw record."
            )
            first_idx = indexed_engagement_ids[engagement_id]
            first_report = consolidated[first_idx]
            for key, val in report.items():
                if val is not None:
                    if first_report.get(key) is None:
                        first_report[key] = val
                    else:
                        assert first_report[key] == val, (
                            f"Mismatch for engagement {engagement_id}, key '{key}': "
                            f"{first_report[key]} != {val}"
                        )
        else:
            indexed_engagement_ids[engagement_id] = len(consolidated)
            consolidated.append(report)
    return consolidated


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def engagement_reports_csv(
    engagement_reports_consolidated: list[dict[str, Any]],
) -> io.BytesIO:
    """Engagement reports in a compressed CSV format."""
    return utils.convert_to_csv(
        engagement_reports_consolidated, _INCLUDED_FIELD_NAMES
    )


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def engagement_reports_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    engagement_reports_csv: io.BytesIO,
) -> None:
    """Engagement reports in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key,
        s3_resource,
        _ENGAGEMENT_REPORTS,
        engagement_reports_csv,
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[engagement_reports_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def engagement_reports_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Engagement reports in a Snowflake table."""
    _common.merge(context, s3_resource, snowflake, _ENGAGEMENT_REPORTS)
