"""TikTok Ads Snowflake-to-S3 export assets."""

import datetime as dt
from pathlib import Path
from typing import Final
from zoneinfo import ZoneInfo

import dagster
from sharkninja.common import constants, env_id
from sharkninja.components import _export_utils
from sharkninja.tiktok_ads_export import _constants

_FILE_FORMAT: Final = "csv.gz"


@dagster.asset(
    name="tiktok_ads_ad_history",
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.S3,
    required_resource_keys={"snowflake", "new_s3_resource"},
)
def tiktok_ads_ad_history(
    context: dagster.AssetExecutionContext,
) -> dagster.MaterializeResult:
    """Hourly snapshot of ``RAW.TIKTOK_ADS.AD_HISTORY`` written to
    ``s3://sn-prod-kyra-data/{env}/tiktok_ads/ad_history/{YYYY-MM-DD}/{HH}.csv.gz``,
    where the date and hour are the run's execution time in
    ``America/New_York``.
    """
    return _export_table(
        context,
        source_table=_constants.AD_HISTORY_SOURCE_TABLE,
        s3_prefix=_constants.AD_HISTORY_S3_PREFIX,
        sql_file_name=_constants.AD_HISTORY_SQL_FILE,
    )


@dagster.asset(
    name="tiktok_ads_ad_report_hourly",
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.S3,
    required_resource_keys={"snowflake", "new_s3_resource"},
)
def tiktok_ads_ad_report_hourly(
    context: dagster.AssetExecutionContext,
) -> dagster.MaterializeResult:
    """Hourly snapshot of ``RAW.TIKTOK_ADS.AD_REPORT_HOURLY`` written to
    ``s3://sn-prod-kyra-data/{env}/tiktok_ads/ad_report_hourly/{YYYY-MM-DD}/{HH}.csv.gz``,
    where the date and hour are the run's execution time in
    ``America/New_York``.
    """
    return _export_table(
        context,
        source_table=_constants.AD_REPORT_HOURLY_SOURCE_TABLE,
        s3_prefix=_constants.AD_REPORT_HOURLY_S3_PREFIX,
        sql_file_name=_constants.AD_REPORT_HOURLY_SQL_FILE,
    )


def _export_table(
    context: dagster.AssetExecutionContext,
    source_table: str,
    s3_prefix: str,
    sql_file_name: str,
) -> dagster.MaterializeResult:
    """Materialization result for a Snowflake table streamed to a gzipped CSV
    in the Kyra S3 bucket."""
    run_at = _run_timestamp(context)
    key = _build_s3_key(s3_prefix, run_at)
    query = _load_sql(sql_file_name)
    return _export_utils.export_query_to_s3(
        context,
        query=query,
        key=key,
        bucket=_constants.BUCKET,
        extra_metadata={
            "source_table": source_table,
            "run_hour": run_at.isoformat(),
        },
    )


def _run_timestamp(context: dagster.AssetExecutionContext) -> dt.datetime:
    """The run's hour-aligned execution timestamp, shared by every asset in the
    run so both tables land in the same ``{YYYY-MM-DD}/{HH}`` partition.

    Read from the schedule-set run tag; falls back to the current hour for
    manual or non-scheduled runs.
    """
    tagged = context.run_tags.get(_constants.RUN_HOUR_TAG)
    if tagged:
        return dt.datetime.fromisoformat(tagged)
    now = dt.datetime.now(ZoneInfo(_constants.TIMEZONE))
    return now.replace(minute=0, second=0, microsecond=0)


def _build_s3_key(s3_prefix: str, run_at: dt.datetime) -> str:
    """The env-scoped, date/hour-partitioned S3 key for an export object."""
    env_prefix = str(env_id.path).strip("/")
    parts = [
        part
        for part in (
            env_prefix,
            s3_prefix,
            run_at.strftime("%Y-%m-%d"),
            f"{run_at.strftime('%H')}.{_FILE_FORMAT}",
        )
        if part
    ]
    return "/".join(parts)


def _load_sql(file_name: str) -> str:
    """The SQL query text loaded from the module's ``sql/`` directory."""
    sql_path = Path(__file__).parent.parent / "sql" / file_name
    return sql_path.read_text(encoding="utf-8")
