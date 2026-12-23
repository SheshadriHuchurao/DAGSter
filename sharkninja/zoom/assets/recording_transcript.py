"""In this module are recording transcript Dagster assets."""

import io
import string
from typing import Any, Final, cast

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, partition_utils
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

_INCLUDED_FIELD_NAMES: Final = (_common.RECORDING_ID, _zoom_api.TRANSCRIPT)
_RECORDING_TRANSCRIPTS: Final = _common.define_data_set(
    "recording_transcripts"
)


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def recording_ids_channels(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> list[tuple[str, str]]:
    """Recording IDs with their channels."""
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, _RECORDING_TRANSCRIPTS, connection
        )
        snowflake_client.create_table_declare_schema()
        query = f"""
        SELECT
            recording_id,
            channel
          FROM recordings
            LEFT JOIN recording_transcripts
              USING (recording_id)
          WHERE recording_start_time >= '{context.partition_key} 00:00:00+0000'
            AND recording_end_time <= '{context.partition_key} 23:59:59+0000'
            AND recording_transcripts.recording_id IS NULL;
        """
        context.log.debug(f"Executing query: {query}")
        cursor = connection.cursor()
        cursor.execute(query)
        rows = cursor.fetchall()
        context.log.info(f"Recording ID count: {len(rows)}")
        return cast(list[tuple[str, str]], rows)


@dagster.asset(
    compute_kind=_common.ZOOM_API,
    partitions_def=_common.DAILY_PARTITIONS_DEF,
    ins={"ids_channels": dagster.AssetIn("recording_ids_channels")},
)
def recording_transcripts_json(
    ids_channels: list[tuple[str, str]],
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Recording transcripts downloaded."""
    channel_recording_id_mapping: dict[str, list[str]] = {}
    for row in ids_channels:
        recording_id, channel = row
        if channel in channel_recording_id_mapping:
            channel_recording_id_mapping[channel].append(recording_id)
        else:
            channel_recording_id_mapping[channel] = [recording_id]
    results = []
    for channel, recording_ids in channel_recording_id_mapping.items():
        template = string.Template(
            "/contact_center/recording/transcripts/download/${identifier}"
            f"?type={channel}"
        )
        client = _zoom_api.ParallelClient(
            zoom_resource, template, _common.RECORDING_ID
        )
        channel_results = client.get_specific_entity_info(recording_ids)
        results.extend(channel_results)
    return results


@dagster.asset(
    partitions_def=_common.DAILY_PARTITIONS_DEF,
    ins={"transcripts_json": dagster.AssetIn("recording_transcripts_json")},
)
def recording_transcripts_csv(
    transcripts_json: list[dict[str, Any]],
) -> io.BytesIO:
    """Recording transcripts in a compressed CSV format."""
    return utils.convert_to_csv(transcripts_json, _INCLUDED_FIELD_NAMES)


@dagster.asset(
    partitions_def=_common.DAILY_PARTITIONS_DEF,
    ins={"transcripts_csv": dagster.AssetIn("recording_transcripts_csv")},
)
def recording_transcripts_s3(
    context: dagster.OpExecutionContext,
    s3_resource: s3.S3Resource,
    transcripts_csv: io.BytesIO,
) -> None:
    """Recording transcripts in a compressed CSV format in an S3 bucket."""
    return partition_utils.upload_to_s3(
        context.partition_key,
        s3_resource,
        _RECORDING_TRANSCRIPTS,
        transcripts_csv,
    )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[recording_transcripts_s3],
    partitions_def=_common.DAILY_PARTITIONS_DEF,
)
def recording_transcripts_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Recording transcripts in a Snowflake table."""
    partition_utils.copy_partitions_into_table(
        context, s3_resource, snowflake, _RECORDING_TRANSCRIPTS
    )
