"""In this module are interaction Dagster assets."""

import collections
import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        ("start_time", None),
        ("duration", None),
        ("queue_id", None),
        ("queue_name", None),
        (
            "interaction_info",
            [
                "interaction_id",
                "agent_name",
                "channel_type",
                "associated_ids",
            ],
        ),
        ("engagement_id", None),
        ("direction", None),
        ("disposition", None),
        ("silence_event_count", None),
        ("crosstalk_event_count", None),
        ("hold_event_count", None),
        ("scorecard_name", None),
        (
            "summary",
            [
                "evaluation_score",
                "sentiment_score",
                "engagement_score",
            ],
        ),
        ("primary_language", None),
        ("screen_recording_status", None),
    ]
)
# Omitted attributes:
#
#   Customer PII:
#
#     interaction_info.from
#     interaction_info.to
#     interaction_info.consumer_name

_INTERACTIONS: Final = _common.define_data_set("interactions")


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(
    compute_kind=_common.ZOOM_API, partitions_def=_common.DAILY_PARTITIONS_DEF
)
def interactions_json(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Interactions in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/quality-management/#tag/interactions`.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint="/qm/interactions",
        array_key="interactions",
        time_range=_zoom_api.TimeRange.for_day(context.partition_key),
        # Contrary to what Zoom's documentation promises, if the page
        # size exceeds 100, the Zoom API server raises an internal error.
    )
    client = _zoom_api.SerialClient(zoom_resource)
    raw_results = client.combine_smaller_result_sets(request)
    # Duplicates are returned, so they must be removed.
    interaction_ids = set()
    results = []
    for record in raw_results:
        interaction_id = record["interaction_info"]["interaction_id"]
        # In the data for 2025-08-11, an interaction ID was missing.
        if interaction_id and interaction_id not in interaction_ids:
            results.append(record)
            interaction_ids.add(interaction_id)
    return results


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def interactions_csv(
    interactions_json: list[dict[str, Any]],
) -> io.BytesIO:
    """Interactions info in a compressed CSV format."""
    csv_converter = _common.CSVConverter(_ATTRIBUTE_NAMES)
    return csv_converter.convert(interactions_json)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def interactions_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    interactions_csv: io.BytesIO,
) -> None:
    """Interactions info in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key, s3_resource, _INTERACTIONS, interactions_csv
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[interactions_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def interactions_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Interactions info in a Snowflake table."""
    _common.merge(context, s3_resource, snowflake, _INTERACTIONS)
