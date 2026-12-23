"""In this module are interaction-detail Dagster assets.

Do not rename ``interaction_details_table``: its load starts PII redaction.
"""

import collections
import io
import logging
import string
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_log = logging.getLogger(__name__)

_INTERACTION_INFO = "interaction_info"
_INTERACTION_ID = "interaction_id"
_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        (
            "summary",
            (
                "evaluation_score",
                "sentiment_score",
                "engagement_score",
            ),
        ),
        (
            "metrics",
            (
                "talk_to_listen_ratio",
                "longest_monolog",
                "talk_speed",
                "filler_words",
                "patience",
            ),
        ),
        ("start_time", None),
        ("duration", None),
        ("queue_id", None),
        ("queue_name", None),
        ("recording_url", None),
        ("screen_recording_urls", None),
        (
            "transcript_body",
            (
                "meeting_id",
                "account_id",
                "host_id",
                "recording_start",
                "recording_end",
                "language",
                "speakers",
                "items",
            ),
        ),
        ("language", None),
        ("interaction_summary", None),
        (
            _INTERACTION_INFO,
            (
                "from",
                "to",
                _INTERACTION_ID,
                "agent_name",
                "consumer_name",
                "channel_type",
                "evaluator_name",
                "scorecard_name",
                "scorecard_id",
                "evaluator_user_id",
                "evaluation_score",
                "evaluations",
                "associated_ids",
            ),
        ),
        ("screen_recording_status", None),
        ("engagement_id", None),
        ("silence_events", None),
        ("crosstalk_events", None),
        ("hold_events", None),
        ("direction", None),
        (
            "analysis",
            (
                "topics",
                "indicators",
                "next_steps",
                "good_questions",
            ),
        ),
    ]
)

_INTERACTION_DETAILS: Final = _common.define_data_set("interaction_details")
_ENDPOINT_TEMPLATE: Final = string.Template("/qm/interactions/${identifier}")


@dagster.asset(
    compute_kind=_common.ZOOM_API,
    partitions_def=_common.DAILY_PARTITIONS_DEF,
    ins={"interaction_list": dagster.AssetIn("interactions_json")},
)
def interaction_details_json(
    zoom_resource: _zoom_api.Resource,
    interaction_list: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Interaction details in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/quality-management/
    #tag/interactions/GET/qm/interactions/{interactionId}`.
    """
    client = _zoom_api.ParallelClient(
        zoom_resource, _ENDPOINT_TEMPLATE, _INTERACTION_ID
    )
    interaction_ids = [
        i["interaction_info"][_INTERACTION_ID] for i in interaction_list
    ]
    return client.get_specific_entity_info(interaction_ids)


@dagster.asset(
    partitions_def=_common.DAILY_PARTITIONS_DEF,
    ins={"details": dagster.AssetIn("interaction_details_json")},
)
def interaction_details_csv(
    context: dagster.AssetExecutionContext,
    details: list[dict[str, Any]],
) -> io.BytesIO:
    """Interaction details in a compressed CSV format."""
    csv_converter = _common.CSVConverter(_ATTRIBUTE_NAMES)
    for record in details:
        interaction_id = record[_INTERACTION_ID]
        if "errorCode" in record:
            context.log.error(f'Error in record for "{interaction_id}"')
            continue
        try:
            csv_converter.extract_attribute_values(record)
        except KeyError as e:
            context.log.error(
                f'Missing attribute in record for "{interaction_id}".\nError: {e}'
            )
    return csv_converter.convert_to_byte_stream()


@dagster.asset(
    partitions_def=_common.DAILY_PARTITIONS_DEF,
    ins={"csv_formatted": dagster.AssetIn("interaction_details_csv")},
)
def interaction_details_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    csv_formatted: io.BytesIO,
) -> None:
    """Interaction details in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key,
        s3_resource,
        _INTERACTION_DETAILS,
        csv_formatted,
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[interaction_details_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def interaction_details_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Interactions details in a Snowflake table."""
    _common.merge(context, s3_resource, snowflake, _INTERACTION_DETAILS)
