"""Kyra Snowflake-to-S3 export assets."""

import datetime as dt
from pathlib import Path
from typing import Final
from zoneinfo import ZoneInfo

import dagster
from sharkninja.common import constants, env_id
from sharkninja.components import _export_utils
from sharkninja.kyra import _constants

_FILE_FORMAT: Final = "csv.gz"


@dagster.asset(
    name="tiktok_shop_video_performance",
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.S3,
    required_resource_keys={"snowflake", "new_s3_resource"},
)
def tiktok_shop_video_performance(
    context: dagster.AssetExecutionContext,
) -> dagster.MaterializeResult:
    """Daily snapshot of
    ``PROD.DATA_STORE.TIKTOK_SHOP_VIDEO_PERFORMANCE`` written to
    ``s3://sn-prod-kyra-data/{env}/tiktok_shop_video_performance/{YYYY-MM-DD}.csv.gz``,
    where ``{YYYY-MM-DD}`` is the run's execution date in
    ``America/New_York``.
    """
    run_date = dt.datetime.now(ZoneInfo(_constants.TIMEZONE)).date()
    key = _build_s3_key(run_date)
    query = _load_sql("tiktok_shop_video_performance.sql")
    return _export_utils.export_query_to_s3(
        context,
        query=query,
        key=key,
        bucket=_constants.BUCKET,
        extra_metadata={"run_date": run_date.isoformat()},
    )


def _build_s3_key(run_date: dt.date) -> str:
    """Builds the env-scoped S3 key for the daily snapshot."""
    env_prefix = str(env_id.path).strip("/")
    parts = [
        part
        for part in (
            env_prefix,
            _constants.S3_PREFIX,
            f"{run_date.isoformat()}.{_FILE_FORMAT}",
        )
        if part
    ]
    return "/".join(parts)


def _load_sql(file_name: str) -> str:
    """Loads a SQL query from the ``sql/`` directory."""
    sql_path = Path(__file__).parent.parent / "sql" / file_name
    return sql_path.read_text(encoding="utf-8")
