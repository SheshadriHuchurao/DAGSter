"""Dagster assets for the Meltwater saved-search snapshot.

Chain (daily-partitioned, UTC): fetch -> in_s3 -> load.

Unfiltered: the endpoint costs one call whatever it returns. Each run writes
its own timestamped S3 file, so the append stays idempotent via load history.
"""

from typing import Any

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants

from .. import _api, _constants, _snowflake
from ..partitions import daily_partitions_def
from . import _common, _upload


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    partitions_def=daily_partitions_def,
)
def meltwater_searches(
    context: dagster.AssetExecutionContext,
) -> list[dict[str, Any]]:
    """All saved searches in the Meltwater account.

    A saved search is a stored query someone set up in Meltwater; each one
    tracks a brand, product or competitor.

    Grain: one record per saved search.
    """
    api_key = _common.resolve_api_key()

    searches = _api.fetch_searches(api_key, context.log)
    records = _api.to_search_records(searches, context.log)
    context.add_output_metadata({"search_count": len(records)})
    return records


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.S3,
    partitions_def=daily_partitions_def,
    ins={"records": dagster.AssetIn(key="meltwater_searches")},
)
def meltwater_searches_file_s3(
    context: dagster.AssetExecutionContext,
    records: list[dict[str, Any]],
    new_s3_resource: s3.S3Resource,
) -> str:
    """The saved-search list written to S3 as a single JSON file.

    Every run writes a new file instead of overwriting the previous one, so
    S3 keeps every day's snapshot.
    """
    return _upload.upload_records(
        context=context,
        records=records,
        new_s3_resource=new_s3_resource,
        s3_prefix=_constants.S3_PREFIX_SEARCHES,
        file_name=_constants.SEARCHES_FILE_NAME,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    partitions_def=daily_partitions_def,
    ins={"staged_file": dagster.AssetIn(key="meltwater_searches_file_s3")},
)
def meltwater_searches_snowflake(
    context: dagster.AssetExecutionContext,
    staged_file: str,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> dagster.MaterializeResult:
    """The saved-search list added to MELTWATER.SEARCHES.

    Grain: one row per saved search per run, identified by
    (search_id, _retrieved_at). Rows are added and never replaced, so the
    table builds a history of which searches existed on each day. Take the
    latest _retrieved_at per search_id for the current picture.
    """
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_tables()
        client.create_stage_from_env_vars(
            _constants.S3_PREFIX_SEARCHES, _constants.SEARCHES_STAGE
        )
        client.copy_searches_into_table(_constants.SEARCHES_STAGE, staged_file)
    return dagster.MaterializeResult(metadata={"staged_file": staged_file})
