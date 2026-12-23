"""Dagster assets for the Meltwater analytics summaries.

Chain (daily-partitioned, UTC): fetch -> in_s3 -> load.

Covers the searches in ANALYTICS_SEARCH_IDS, one call per (search, country
scope). See meltwater.md for scope, cost and failure modes.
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
def meltwater_analytics(
    context: dagster.AssetExecutionContext,
    meltwater_searches: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """One day of Meltwater metrics for each tracked search and market.

    Mention volume, hourly trend, countries, languages and sentiment. Fetched
    once for all markets combined, then once each for US, GB, DE and FR - the
    ISO 3166-1 alpha-2 codes stored in country_scope, where GB is the UK.

    Grain: one record per search and market.
    """
    api_key, targets = _common.resolve_targets(
        context, meltwater_searches, len(_constants.COUNTRY_SCOPES)
    )
    # The whole run's cost, not just this fan-out's: see check_run_budget.
    _api.check_run_budget(len(targets), context.log)

    return _common.run_fetch(
        context, api_key, targets, _api.fetch_search_summaries
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.S3,
    partitions_def=daily_partitions_def,
    ins={"records": dagster.AssetIn(key="meltwater_analytics")},
)
def meltwater_analytics_file_s3(
    context: dagster.AssetExecutionContext,
    records: list[dict[str, Any]],
    new_s3_resource: s3.S3Resource,
) -> str:
    """The day's metrics written to S3 as a single JSON file.

    Every run writes a new file instead of overwriting the previous one.
    """
    return _upload.upload_records(
        context=context,
        records=records,
        new_s3_resource=new_s3_resource,
        s3_prefix=_constants.S3_PREFIX_SEARCH_ANALYTICS,
        file_name=_constants.SEARCH_ANALYTICS_FILE_NAME,
    )


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    partitions_def=daily_partitions_def,
    ins={"staged_file": dagster.AssetIn(key="meltwater_analytics_file_s3")},
)
def meltwater_analytics_snowflake(
    context: dagster.AssetExecutionContext,
    staged_file: str,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> dagster.MaterializeResult:
    """The day's metrics written to MELTWATER.SEARCH_ANALYTICS.

    Grain: one row per (search_id, country_scope, report_date), which is also
    the MERGE key. Re-running a day replaces that day's rows rather than
    adding duplicates.

    country_scope is ALL or a market code. The market rows do not sum to the
    ALL row, because ALL also covers the rest of the world.
    """
    report_date = context.partition_key
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_tables()
        client.create_stage_from_env_vars(
            _constants.S3_PREFIX_SEARCH_ANALYTICS,
            _constants.SEARCH_ANALYTICS_STAGE,
        )
        client.merge_analytics_into_table(
            _constants.SEARCH_ANALYTICS_STAGE,
            staged_file,
        )
    return dagster.MaterializeResult(
        metadata={"staged_file": staged_file, "report_date": report_date}
    )
