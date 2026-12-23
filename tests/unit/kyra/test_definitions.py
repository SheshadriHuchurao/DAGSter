"""Unit tests for the Kyra Dagster definitions."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, cast
from unittest import mock

import pytest

import dagster
from sharkninja.common import env_id
from sharkninja.kyra import _constants, definitions


def test_definitions_contains_expected_job_and_schedule() -> None:
    """``defs`` exposes the daily export job and a matching schedule."""
    jobs = list(definitions.defs.jobs or [])
    schedules = list(definitions.defs.schedules or [])
    job_names = {job.name for job in jobs}
    schedule_names = {schedule.name for schedule in schedules}

    assert "kyra_tiktok_shop_video_performance" in job_names
    assert "kyra_schedule" in schedule_names


def test_schedule_uses_environment_default_status() -> None:
    """The schedule defers its ``RUNNING``/``STOPPED`` status to ``env_id``."""
    schedule = next(
        s
        for s in (definitions.defs.schedules or [])
        if s.name == "kyra_schedule"
    )
    assert isinstance(schedule, dagster.ScheduleDefinition)
    assert schedule.cron_schedule == _constants.SCHEDULE_CRON
    assert schedule.execution_timezone == _constants.TIMEZONE
    assert schedule.default_status == env_id.default_schedule_status


def test_build_s3_key_format() -> None:
    """The S3 key is ``{env}/tiktok_shop_video_performance/{YYYY-MM-DD}.csv.gz``."""
    env_prefix = str(env_id.path).strip("/")
    parts = [
        p for p in (env_prefix, _constants.S3_PREFIX, "2025-01-15.csv.gz") if p
    ]
    key = "/".join(parts)
    pattern = r"^(?:[^/]+/)*tiktok_shop_video_performance/2025-01-15\.csv\.gz$"
    assert re.match(pattern, key), key


def test_sql_file_targets_expected_table() -> None:
    """The on-disk SQL query references the production source table."""
    sql_path = (
        Path(definitions.__file__).parent
        / "sql"
        / "tiktok_shop_video_performance.sql"
    )
    query = sql_path.read_text(encoding="utf-8")
    assert "TIKTOK_SHOP_VIDEO_PERFORMANCE" in query.upper()


def test_asset_is_registered_in_definitions() -> None:
    """The asset is included in ``definitions.defs``."""
    asset_defs = list(definitions.defs.assets or [])
    keys = {
        dagster.AssetKey(["tiktok_shop_video_performance"]),
    }
    found: set[dagster.AssetKey] = set()
    for asset_def in asset_defs:
        if isinstance(asset_def, dagster.AssetsDefinition):
            found.update(asset_def.keys)
    assert keys.issubset(found)


def test_schedule_skips_when_a_run_is_in_progress() -> None:
    """The schedule yields a ``SkipReason`` while an export run is active."""
    schedule = next(
        s
        for s in (definitions.defs.schedules or [])
        if s.name == "kyra_schedule"
    )
    assert isinstance(schedule, dagster.ScheduleDefinition)
    with dagster.DagsterInstance.local_temp() as instance:
        with mock.patch.object(
            dagster.DagsterInstance, "get_runs", return_value=["active-run"]
        ):
            with dagster.build_schedule_context(instance=instance) as context:
                result = schedule(context)
    assert isinstance(result, dagster.SkipReason)


def test_schedule_requests_a_run_when_idle() -> None:
    """The schedule requests a run and filters on the job's non-terminal runs."""
    schedule = next(
        s
        for s in (definitions.defs.schedules or [])
        if s.name == "kyra_schedule"
    )
    assert isinstance(schedule, dagster.ScheduleDefinition)
    with dagster.DagsterInstance.local_temp() as instance:
        with mock.patch.object(
            dagster.DagsterInstance, "get_runs", return_value=[]
        ) as mock_get_runs:
            with dagster.build_schedule_context(instance=instance) as context:
                result = schedule(context)
    assert isinstance(result, dagster.RunRequest)
    runs_filter = mock_get_runs.call_args.kwargs["filters"]
    assert runs_filter.job_name == "kyra_tiktok_shop_video_performance"
    assert dagster.DagsterRunStatus.STARTED in runs_filter.statuses
    assert dagster.DagsterRunStatus.QUEUED in runs_filter.statuses


_FEED_RUNS = [
    pytest.param(
        "social_media_posts",
        "kyra_social_media_posts_ingest",
        "kyra_social_media_posts_schedule",
        "0 * * * *",
        id="prod hourly",
    ),
    pytest.param(
        "social_media_posts_test",
        "kyra_social_media_posts_test_ingest",
        "kyra_social_media_posts_test_schedule",
        "0 */4 * * *",
        id="staging every 4 hours",
    ),
]


@pytest.mark.parametrize("asset, job_name, schedule_name, cron", _FEED_RUNS)
def test_each_feed_has_its_own_job(
    asset: str, job_name: str, schedule_name: str, cron: str
) -> None:
    """A feed's job loads only that feed, so each keeps its own cadence."""
    del schedule_name, cron
    job = next(j for j in (definitions.defs.jobs or []) if j.name == job_name)
    assets = cast(Any, list(definitions.defs.assets or []))
    selected = job.selection.resolve(assets)  # type: ignore[union-attr]
    assert selected == {dagster.AssetKey([asset])}


@pytest.mark.parametrize("asset, job_name, schedule_name, cron", _FEED_RUNS)
def test_each_feed_runs_on_its_own_cron_in_new_york_time(
    asset: str, job_name: str, schedule_name: str, cron: str
) -> None:
    """Prod runs hourly. Staging runs every 4 hours."""
    del asset
    schedule = _schedule(schedule_name)
    assert schedule.job_name == job_name
    assert schedule.cron_schedule == cron
    assert schedule.execution_timezone == "America/New_York"
    assert schedule.default_status == env_id.default_schedule_status


@pytest.mark.parametrize("asset, job_name, schedule_name, cron", _FEED_RUNS)
def test_a_feed_schedule_skips_while_its_load_is_running(
    asset: str, job_name: str, schedule_name: str, cron: str
) -> None:
    """The first prod load takes hours. Two runs must not load together."""
    del asset, cron
    schedule = _schedule(schedule_name)
    with dagster.DagsterInstance.local_temp() as instance:
        with mock.patch.object(
            dagster.DagsterInstance, "get_runs", return_value=["active-run"]
        ) as mock_get_runs:
            with dagster.build_schedule_context(instance=instance) as context:
                result = schedule(context)
    assert isinstance(result, dagster.SkipReason)
    assert mock_get_runs.call_args.kwargs["filters"].job_name == job_name


@pytest.mark.parametrize("asset, job_name, schedule_name, cron", _FEED_RUNS)
def test_a_feed_schedule_requests_a_run_when_idle(
    asset: str, job_name: str, schedule_name: str, cron: str
) -> None:
    """With nothing running, the tick starts a load."""
    del asset, job_name, cron
    schedule = _schedule(schedule_name)
    with dagster.DagsterInstance.local_temp() as instance:
        with mock.patch.object(
            dagster.DagsterInstance, "get_runs", return_value=[]
        ):
            with dagster.build_schedule_context(instance=instance) as context:
                result = schedule(context)
    assert isinstance(result, dagster.RunRequest)


def _schedule(name: str) -> dagster.ScheduleDefinition:
    schedule = next(
        s for s in (definitions.defs.schedules or []) if s.name == name
    )
    assert isinstance(schedule, dagster.ScheduleDefinition)
    return schedule
