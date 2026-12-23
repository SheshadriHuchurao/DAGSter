"""In this module are engagement-survey Dagster assets."""

import csv
import io
import string
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils, utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common, engagement

_NOT_TRIGGERED: Final = 404
_NOT_ANSWERED: Final = 444
_TRIGGERED: Final = "triggered"
_ANSWERED: Final = "answered"
_SURVEY_STATUS_FIELD_NAMES: Final = (
    _common.ENGAGEMENT_ID,
    _TRIGGERED,
    _ANSWERED,
)
_SURVEY_FIELD_NAMES: Final = (
    "survey_id",
    "survey_name",
    _common.ENGAGEMENT_ID,
    "queue_id",
    "queue_name",
    "flow_id",
    "flow_name",
    "survey_trigger_level",
    "survey_results",
)
_SURVEY_STATUSES: Final = _common.define_data_set("survey_statuses")
_SURVEYS: Final = _common.define_data_set("surveys")
_ENDPOINT_TEMPLATE: Final = string.Template(
    "/contact_center/engagements/${identifier}/survey"
)


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(
    compute_kind=_common.ZOOM_API,
    partitions_def=_common.DAILY_PARTITIONS_DEF,
    # The asset `survey_api_responses` depends upon `engagements_json`
    # only because of the Zoom API rate limit. The two assets cannot be
    # materialized simultaneously.
    deps=[engagement.engagements_json],
)
def survey_api_responses(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
    engagement_ids: list[str],
) -> list[dict[str, Any]]:
    """Responses from the engagement-survey endpoint of the Zoom API.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/engagements/GET/contact_center/engagements/{engagementId}/survey`.
    """
    client = _zoom_api.ParallelClient(
        zoom_resource, _ENDPOINT_TEMPLATE, _common.ENGAGEMENT_ID
    )
    responses = client.get_specific_entity_info(engagement_ids)
    for response in responses:
        code = response.get(_zoom_api.CODE)
        engagement_id = response[_common.ENGAGEMENT_ID]
        if code is not None:
            if code not in (_NOT_TRIGGERED, _NOT_ANSWERED):
                context.log.error(response)
                raise RuntimeError(
                    f"The code `{code}` is unexpected. "
                    f"The engagement id is `{engagement_id}`."
                )
        else:
            # We catch unexpected fields in this asset, so an automatic retry of
            # this job starts at this asset rather than the next one
            # (`survey_csv`).
            for field_name in response:
                if field_name not in _SURVEY_FIELD_NAMES:
                    context.log.error(response)
                    raise RuntimeError(
                        f"Unexpected field `{field_name}` in response. "
                        f"The engagement id is `{engagement_id}`."
                    )
    return responses


@dagster.multi_asset(
    outs={
        "survey_statuses_csv": dagster.AssetOut(
            description="Engagement-survey statuses in a compressed CSV format"
        ),
        "surveys_csv": dagster.AssetOut(
            description="Engagement survey in a compressed CSV format"
        ),
    },
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def survey_csv(
    survey_api_responses: list[dict[str, Any]],
) -> tuple[io.BytesIO, io.BytesIO]:
    """Engagement-survey data in a compressed CSV format."""
    status_text_stream = io.StringIO()
    status_writer = csv.DictWriter(
        status_text_stream, _SURVEY_STATUS_FIELD_NAMES
    )
    status_writer.writeheader()
    survey_text_stream = io.StringIO()
    survey_writer = csv.DictWriter(survey_text_stream, _SURVEY_FIELD_NAMES)
    survey_writer.writeheader()
    for response in survey_api_responses:
        status_row = {}
        status_row[_common.ENGAGEMENT_ID] = response[_common.ENGAGEMENT_ID]
        code = response.get(_zoom_api.CODE)
        if code is None:
            status_row[_TRIGGERED] = True
            status_row[_ANSWERED] = True
            survey_writer.writerow(response)
        elif code == _NOT_TRIGGERED:
            status_row[_TRIGGERED] = False
            status_row[_ANSWERED] = False
        elif code == _NOT_ANSWERED:
            status_row[_TRIGGERED] = True
            status_row[_ANSWERED] = False
        status_writer.writerow(status_row)
    return (
        utils.convert_to_byte_stream(status_text_stream),
        utils.convert_to_byte_stream(survey_text_stream),
    )


@dagster.asset(
    compute_kind=constants.S3, partitions_def=_common.DAILY_PARTITIONS_DEF
)
def survey_statuses_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    survey_statuses_csv: io.BytesIO,
) -> None:
    """Engagement-survey statuses in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key,
        s3_resource,
        _SURVEY_STATUSES,
        survey_statuses_csv,
    )


@dagster.asset(
    compute_kind=constants.S3, partitions_def=_common.DAILY_PARTITIONS_DEF
)
def surveys_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    surveys_csv: io.BytesIO,
) -> None:
    """Engagement surveys in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key, s3_resource, _SURVEYS, surveys_csv
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[survey_statuses_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def survey_statuses_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Engagement-survey statuses in a Snowflake table."""
    _common.merge(context, s3_resource, snowflake, _SURVEY_STATUSES)


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[surveys_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def surveys_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Engagement surveys in a Snowflake table."""
    _common.merge(context, s3_resource, snowflake, _SURVEYS)
