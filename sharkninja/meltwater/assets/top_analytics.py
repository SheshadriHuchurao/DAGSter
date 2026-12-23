"""Dagster assets for the Meltwater top-N breakdowns.

Chain (daily-partitioned, UTC): fetch -> in_s3 -> load.

Covers seven breakdowns - topics, keyphrases, entities, tags, and sources
split into platforms, publications and influencers - over the same searches
as the other chains. One call each per (search, market). See meltwater.md
for the budget.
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
    deps=[dagster.AssetKey("meltwater_engagement")],
)
def meltwater_top_analytics(
    context: dagster.AssetExecutionContext,
    meltwater_searches: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """One day of Meltwater top-N breakdowns per tracked search and market.

    What the conversation was about: topics, keyphrases, entities and tags,
    plus what carried it - which platforms, which publications, which
    authors. Each is its own call.

    Grain: one record per search, market and analytic type.
    """
    api_key, targets = _common.resolve_targets(
        context, meltwater_searches, _api.top_analytics_call_count(1)
    )
    _api.check_run_budget(len(targets), context.log)

    return _common.run_fetch(
        context, api_key, targets, _api.fetch_top_analytics
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.S3,
    partitions_def=daily_partitions_def,
    ins={"records": dagster.AssetIn(key="meltwater_top_analytics")},
)
def meltwater_top_analytics_file_s3(
    context: dagster.AssetExecutionContext,
    records: list[dict[str, Any]],
    new_s3_resource: s3.S3Resource,
) -> str:
    """The day's breakdowns written to S3 as a single JSON file.

    Every run writes a new file instead of overwriting the previous one.
    """
    return _upload.upload_records(
        context=context,
        records=records,
        new_s3_resource=new_s3_resource,
        s3_prefix=_constants.S3_PREFIX_SEARCH_TOP_ANALYTICS,
        file_name=_constants.SEARCH_TOP_ANALYTICS_FILE_NAME,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    partitions_def=daily_partitions_def,
    ins={
        "staged_file": dagster.AssetIn(key="meltwater_top_analytics_file_s3")
    },
)
def meltwater_top_analytics_snowflake(
    context: dagster.AssetExecutionContext,
    staged_file: str,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> dagster.MaterializeResult:
    """The day's breakdowns written to MELTWATER.SEARCH_TOP_ANALYTICS.

    Grain: one row per (search_id, country_scope, report_date,
    analytic_type), which is also the MERGE key. Re-running a day replaces
    that day's rows rather than adding duplicates.

    The seven breakdowns share this table, so always filter on
    analytic_type - their json_data holds different shapes.
    """
    report_date = context.partition_key
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_tables()
        client.create_stage_from_env_vars(
            _constants.S3_PREFIX_SEARCH_TOP_ANALYTICS,
            _constants.SEARCH_TOP_ANALYTICS_STAGE,
        )
        client.merge_top_analytics_into_table(
            _constants.SEARCH_TOP_ANALYTICS_STAGE,
            staged_file,
        )
    return dagster.MaterializeResult(
        metadata={"staged_file": staged_file, "report_date": report_date}
    )
