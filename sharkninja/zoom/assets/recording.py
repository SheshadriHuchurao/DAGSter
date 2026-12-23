"""In this module are recording Dagster assets."""

import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import _common

_INCLUDED_FIELD_NAMES: Final = (
    _common.RECORDING_ID,
    "cc_queue_id",
    "queue_name",
    "recording_duration",
    "download_url",
    "transcript_url",
    "playback_url",
    "recording_start_time",
    "recording_end_time",
    "user_id",
    "display_name",
    "user_email",
    "recording_type",
    "channel",
    "direction",
    "owner_id",
    "owner_name",
    "owner_type",
    "engagement_id",
    "flow_name",
    "flow_id",
)
# Omitted fields:
#
#   Customer PII:
#
#     "consumer_name"
#     "consumer_number"
#     "consumers"
#
#   Deprecated:
#
#     "queue_id"
#     "channel_type"

_RECORDINGS: Final = _common.define_data_set("recordings")


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(
    compute_kind=_common.ZOOM_API, partitions_def=_common.DAILY_PARTITIONS_DEF
)
def recordings_json(
    context: dagster.AssetExecutionContext,
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Information about engagement recordings in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/recordings/GET/contact_center/recordings`.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint=_zoom_api.RECORDING_ENDPOINT,
        array_key="recordings",
        time_range=_zoom_api.TimeRange.for_day(context.partition_key),
        page_size=_constants.MaxPageSize.MEDIUM,
    )
    client = _zoom_api.SerialClient(zoom_resource)
    return client.combine_smaller_result_sets(request)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def recordings_csv(
    recordings_json: list[dict[str, Any]],
) -> io.BytesIO:
    """Information about engagement recordings in a compressed CSV format."""
    return utils.convert_to_csv(recordings_json, _INCLUDED_FIELD_NAMES)


@dagster.asset(partitions_def=_common.DAILY_PARTITIONS_DEF)
def recordings_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    recordings_csv: io.BytesIO,
) -> None:
    """Recordings info in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key, s3_resource, _RECORDINGS, recordings_csv
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[recordings_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def recordings_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Information about engagement recordings in a Snowflake table."""
    _common.copy_into_table(context, s3_resource, snowflake, _RECORDINGS)


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[recordings_table],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def recordings_duplicates_removed(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """The Snowflake recordings table having duplicate records removed."""
    mapping = {"date_": context.partition_key}
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, _RECORDINGS, connection
        )
        snowflake_client.execute_domain_script(
            "remove_duplicate_recordings", mapping
        )
