"""Dagster assets for the Meltwater engagement measures.

Chain (daily-partitioned, UTC): fetch -> in_s3 -> load.

Covers the same searches as the analytics chain, but costs four calls per
(search, country scope) rather than one. See meltwater.md for the budget.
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
    # Waits for the one before it. No data passes - this is only ordering.
    # The API allows 100 calls a minute. Each chain makes about 85. Two at
    # once is 170 - too many. So they run one after the other.
    deps=[dagster.AssetKey("meltwater_analytics")],
)
def meltwater_engagement(
    context: dagster.AssetExecutionContext,
    meltwater_searches: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """One day of Meltwater engagement measures per tracked search and market.

    How much people interacted: likes, shares, replies, reactions, reach and
    views. All 12 measures arrive over four calls, because the endpoint
    allows only three per call, and are reassembled into one record.

    Grain: one record per search and market.
    """
    api_key, targets = _common.resolve_targets(
        context, meltwater_searches, _api.engagement_call_count(1)
    )
    _api.check_run_budget(len(targets), context.log)

    return _common.run_fetch(
        context, api_key, targets, _api.fetch_engagement_summaries
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.S3,
    partitions_def=daily_partitions_def,
    ins={"records": dagster.AssetIn(key="meltwater_engagement")},
)
def meltwater_engagement_file_s3(
    context: dagster.AssetExecutionContext,
    records: list[dict[str, Any]],
    new_s3_resource: s3.S3Resource,
) -> str:
    """The day's engagement measures written to S3 as a single JSON file.

    Every run writes a new file instead of overwriting the previous one.
    """
    return _upload.upload_records(
        context=context,
        records=records,
        new_s3_resource=new_s3_resource,
        s3_prefix=_constants.S3_PREFIX_SEARCH_ENGAGEMENT,
        file_name=_constants.SEARCH_ENGAGEMENT_FILE_NAME,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    partitions_def=daily_partitions_def,
    ins={"staged_file": dagster.AssetIn(key="meltwater_engagement_file_s3")},
)
def meltwater_engagement_snowflake(
    context: dagster.AssetExecutionContext,
    staged_file: str,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> dagster.MaterializeResult:
    """The day's engagement written to MELTWATER.SEARCH_ENGAGEMENT.

    Grain: one row per (search_id, country_scope, report_date), which is also
    the MERGE key. Re-running a day replaces that day's rows rather than
    adding duplicates. Same grain as SEARCH_ANALYTICS, so the two join
    one-to-one.
    """
    report_date = context.partition_key
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_tables()
        client.create_stage_from_env_vars(
            _constants.S3_PREFIX_SEARCH_ENGAGEMENT,
            _constants.SEARCH_ENGAGEMENT_STAGE,
        )
        client.merge_engagement_into_table(
            _constants.SEARCH_ENGAGEMENT_STAGE,
            staged_file,
        )
    return dagster.MaterializeResult(
        metadata={"staged_file": staged_file, "report_date": report_date}
    )
