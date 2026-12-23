"""Unit tests for the TikTok Ads export Dagster definitions."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from unittest import mock
from zoneinfo import ZoneInfo

import dagster
from sharkninja.common import env_id
from sharkninja.tiktok_ads_export import _constants, definitions
from sharkninja.tiktok_ads_export.assets import tiktok_ads

# pylint: disable=protected-access


def test_definitions_contains_expected_job_and_schedule() -> None:
    """``defs`` exposes the hourly export job and a matching schedule."""
    job_names = {job.name for job in (definitions.defs.jobs or [])}
    schedule_names = {s.name for s in (definitions.defs.schedules or [])}
    assert "tiktok_ads_export_hourly" in job_names
    assert "tiktok_ads_export_schedule" in schedule_names


def test_schedule_uses_environment_configuration() -> None:
    """The schedule uses the module cron, timezone, and env default status."""
    schedule = next(
        s
        for s in (definitions.defs.schedules or [])
        if s.name == "tiktok_ads_export_schedule"
    )
    assert isinstance(schedule, dagster.ScheduleDefinition)
    assert schedule.cron_schedule == _constants.SCHEDULE_CRON
    assert schedule.execution_timezone == _constants.TIMEZONE
    assert schedule.default_status == env_id.default_schedule_status


def test_both_source_tables_are_registered_as_assets() -> None:
    """Both TikTok Ads export assets are included in ``definitions.defs``."""
    expected = {
        dagster.AssetKey(["tiktok_ads_ad_history"]),
        dagster.AssetKey(["tiktok_ads_ad_report_hourly"]),
    }
    found: set[dagster.AssetKey] = set()
    for asset_def in definitions.defs.assets or []:
        if isinstance(asset_def, dagster.AssetsDefinition):
            found.update(asset_def.keys)
    assert expected.issubset(found)


def test_build_s3_key_includes_date_and_hour() -> None:
    """The S3 key is ``{env}/{prefix}/{YYYY-MM-DD}/{HH}.csv.gz``."""
    run_at = dt.datetime(
        2026, 5, 22, 9, 30, tzinfo=ZoneInfo(_constants.TIMEZONE)
    )
    key = tiktok_ads._build_s3_key(_constants.AD_HISTORY_S3_PREFIX, run_at)
    env_prefix = str(env_id.path).strip("/")
    suffix = "tiktok_ads/ad_history/2026-05-22/09.csv.gz"
    assert key == (f"{env_prefix}/{suffix}" if env_prefix else suffix)


def test_sql_files_target_expected_tables() -> None:
    """The on-disk SQL queries reference the production source tables."""
    sql_dir = Path(definitions.__file__).parent / "sql"
    ad_history = (sql_dir / _constants.AD_HISTORY_SQL_FILE).read_text(
        encoding="utf-8"
    )
    ad_report = (sql_dir / _constants.AD_REPORT_HOURLY_SQL_FILE).read_text(
        encoding="utf-8"
    )
    assert "RAW.TIKTOK_ADS.AD_HISTORY" in ad_history.upper()
    assert "RAW.TIKTOK_ADS.AD_REPORT_HOURLY" in ad_report.upper()


def test_run_timestamp_uses_run_tag() -> None:
    """``_run_timestamp`` parses the hour pinned by the schedule's run tag."""
    context = mock.Mock()
    context.run_tags = {_constants.RUN_HOUR_TAG: "2026-05-22T14:00:00-04:00"}
    result = tiktok_ads._run_timestamp(context)
    assert result == dt.datetime.fromisoformat("2026-05-22T14:00:00-04:00")


def test_run_timestamp_falls_back_to_current_hour() -> None:
    """Without the tag, ``_run_timestamp`` returns the truncated current hour."""
    context = mock.Mock()
    context.run_tags = {}
    result = tiktok_ads._run_timestamp(context)
    assert result.minute == 0
    assert result.second == 0
    assert result.microsecond == 0
    assert result.tzinfo is not None


def test_schedule_pins_run_hour_tag_and_run_key() -> None:
    """An idle tick pins the scheduled hour as the run tag and run key."""
    schedule = definitions._export_schedule
    when = dt.datetime(
        2026, 5, 22, 14, 0, tzinfo=ZoneInfo(_constants.TIMEZONE)
    )
    with dagster.DagsterInstance.local_temp() as instance:
        with mock.patch.object(
            definitions.utils, "skip_reason_if_job_running", return_value=None
        ):
            context = dagster.build_schedule_context(
                instance=instance, scheduled_execution_time=when
            )
            data = schedule.evaluate_tick(context)
    run_requests = data.run_requests
    assert run_requests
    request = run_requests[0]
    assert request.run_key == when.isoformat()
    assert request.tags[_constants.RUN_HOUR_TAG] == when.isoformat()
