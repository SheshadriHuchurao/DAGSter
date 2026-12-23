"""Unit tests for the TrackIT Dagster definitions."""

from __future__ import annotations

from typing import cast
from unittest import mock

import dagster
from sharkninja.common import env_id
from sharkninja.trackit import _constants, definitions

_JOB_NAME = "trackit_active_shipments"
_SCHEDULE_NAME = "trackit_active_shipments_schedule"


def test_definitions_contains_expected_job_and_schedule() -> None:
    """``defs`` exposes the daily active-shipments job and its schedule."""
    job_names = {job.name for job in (definitions.defs.jobs or [])}
    schedule_names = {s.name for s in (definitions.defs.schedules or [])}
    assert _JOB_NAME in job_names
    assert _SCHEDULE_NAME in schedule_names


def test_schedule_uses_environment_default_status() -> None:
    """The schedule defers its ``RUNNING``/``STOPPED`` status to ``env_id``."""
    schedule = next(
        s
        for s in (definitions.defs.schedules or [])
        if s.name == _SCHEDULE_NAME
    )
    assert isinstance(schedule, dagster.ScheduleDefinition)
    assert schedule.cron_schedule == _constants.SCHEDULE_CRON
    assert schedule.execution_timezone == _constants.TIMEZONE
    assert schedule.default_status == env_id.default_schedule_status


def test_all_assets_are_registered() -> None:
    """Every asset in the pipeline is included in ``definitions.defs``."""
    expected = {
        dagster.AssetKey(["trackit_shipments_to_s3"]),
        dagster.AssetKey(["trackit_shipments_snowflake_stage"]),
        dagster.AssetKey(["trackit_load_shipments_to_snowflake"]),
    }
    found: set[dagster.AssetKey] = set()
    for asset_def in definitions.defs.assets or []:
        if isinstance(asset_def, dagster.AssetsDefinition):
            found.update(asset_def.keys)
    assert expected.issubset(found)


def _evaluate_schedule(active_runs: list[object]) -> object:
    """The schedule's decision given the currently non-terminal runs."""
    schedule = cast(
        dagster.ScheduleDefinition,
        next(
            s
            for s in (definitions.defs.schedules or [])
            if s.name == _SCHEDULE_NAME
        ),
    )
    with dagster.DagsterInstance.local_temp() as instance:
        with mock.patch.object(
            dagster.DagsterInstance, "get_runs", return_value=active_runs
        ):
            with dagster.build_schedule_context(instance=instance) as context:
                return schedule(context)


def test_schedule_skips_when_running_else_requests() -> None:
    """Skips a tick while a load run is active; requests one when idle."""
    assert isinstance(_evaluate_schedule(["active-run"]), dagster.SkipReason)
    assert isinstance(_evaluate_schedule([]), dagster.RunRequest)
