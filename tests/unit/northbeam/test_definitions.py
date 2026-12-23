"""Unit tests for the Northbeam Dagster definitions."""

from __future__ import annotations

from unittest import mock

import dagster
from sharkninja.common import env_id
from sharkninja.northbeam import _constants, definitions

_SCHEDULE_NAME = "northbeam_orders_schedule"
_JOB_NAME = "northbeam_orders"
_ASSET_KEY = dagster.AssetKey(["d2c_united_states_orders"])


def _schedule() -> dagster.ScheduleDefinition:
    """The module's only schedule."""
    schedule = next(
        s
        for s in (definitions.defs.schedules or [])
        if s.name == _SCHEDULE_NAME
    )
    assert isinstance(schedule, dagster.ScheduleDefinition)
    return schedule


def _evaluate_schedule(active_runs: list[object]) -> object:
    """The schedule's decision when the given runs are not finished."""
    with dagster.DagsterInstance.local_temp() as instance:
        with mock.patch.object(
            dagster.DagsterInstance, "get_runs", return_value=active_runs
        ):
            with dagster.build_schedule_context(instance=instance) as context:
                return _schedule()(context)


def test_definitions_expose_the_job_and_schedule() -> None:
    """``defs`` carries the orders job and its one schedule."""
    job_names = {job.name for job in (definitions.defs.jobs or [])}
    schedule_names = {s.name for s in (definitions.defs.schedules or [])}

    assert _JOB_NAME in job_names
    assert schedule_names == {_SCHEDULE_NAME}


def test_definitions_are_loadable() -> None:
    """The definitions resolve with a Snowflake resource.

    An asset and a job with the same name break the whole code location.
    """
    dagster.Definitions.validate_loadable(
        dagster.Definitions.merge(
            definitions.defs,
            dagster.Definitions(resources={"snowflake": mock.MagicMock()}),
        )
    )


def test_job_carries_the_domain_tag() -> None:
    """``utils.define_asset_job`` stamps the domain tag onto the job."""
    job = next(
        job for job in (definitions.defs.jobs or []) if job.name == _JOB_NAME
    )
    assert (job.tags or {})["domain"] == str(_constants.DOMAIN)


def test_schedule_defers_its_status_to_the_environment() -> None:
    """The schedule stays stopped in DEV and runs in STG and PROD."""
    schedule = _schedule()

    assert schedule.cron_schedule == _constants.SCHEDULE_CRON
    assert schedule.execution_timezone == _constants.TIMEZONE
    assert schedule.default_status == env_id.default_schedule_status


def test_schedule_sends_at_least_eight_times_a_day() -> None:
    """Northbeam needs at least 8 sends a day."""
    minute, hour = _constants.SCHEDULE_CRON.split()[:2]

    assert minute.isdigit()
    assert hour.startswith("*/")
    assert 24 // int(hour.removeprefix("*/")) >= 8


def test_schedule_skips_a_tick_while_a_run_sends() -> None:
    """A tick skips while a run is in progress, and starts a run when idle."""
    assert isinstance(_evaluate_schedule(["active-run"]), dagster.SkipReason)
    assert isinstance(_evaluate_schedule([]), dagster.RunRequest)


def test_asset_is_registered_without_partitions() -> None:
    """The change feed is one asset with no partitions."""
    asset = next(
        asset
        for asset in (definitions.defs.assets or [])
        if isinstance(asset, dagster.AssetsDefinition)
        and _ASSET_KEY in asset.keys
    )

    assert asset.partitions_def is None
