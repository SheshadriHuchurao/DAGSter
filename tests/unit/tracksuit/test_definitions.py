"""Unit tests for the Tracksuit definitions and weekly schedule."""

import datetime
import re
from collections.abc import Iterator
from typing import Any
from unittest import mock

import pytest

import dagster
from sharkninja.common import env_id
from sharkninja.tracksuit import _api, _constants, definitions

# A Monday tick, when April to October 2026 are complete months.
TICK = datetime.datetime(2026, 11, 23, 10, tzinfo=datetime.UTC)
ASSET_KEYS = [asset.key for asset in definitions.all_assets]
WAVES = [f"2026-{month:02d}-01" for month in range(4, 11)]


def _context(
    instance: dagster.DagsterInstance,
) -> dagster.ScheduleEvaluationContext:
    """A schedule context at the tick."""
    return dagster.build_schedule_context(
        instance=instance, scheduled_execution_time=TICK
    )


def _mark_loaded(
    instance: dagster.DagsterInstance,
    wave: str,
    keys: list[dagster.AssetKey],
) -> None:
    """Records the assets as loaded for one wave."""
    for key in keys:
        instance.report_runless_asset_event(
            dagster.AssetMaterialization(asset_key=key, partition=wave)
        )


def _funnel(waves: list[str]) -> dict[str, Any]:
    """A funnel body with one row for each wave."""
    return {"items": [{"period_start": f"{wave}T00:00:00Z"} for wave in waves]}


@pytest.fixture(name="instance")
def fixture_instance() -> Iterator[dagster.DagsterInstance]:
    """An empty Dagster instance."""
    with dagster.instance_for_test() as instance:
        yield instance


@pytest.fixture(name="in_prod")
def fixture_in_prod() -> Iterator[None]:
    """The schedule running in prod, with no run going."""
    with (
        mock.patch.object(
            definitions.env_id, "environment", env_id.Environment.PROD
        ),
        mock.patch.object(
            definitions.utils, "skip_reason_if_job_running", return_value=None
        ),
    ):
        yield


class TestJobAndSchedule:
    """Tests for the job and schedule settings."""

    def test_job_runs_every_asset_in_process(self) -> None:
        """One process keeps every step on one shared rate limit."""
        job = definitions.tracksuit_job
        assert job.name == "tracksuit_ingest"
        assert job.executor_def is dagster.in_process_executor
        assert (job.tags or {}).get("domain") == "tracksuit"
        assert {key.path[-1] for key in ASSET_KEYS} == {
            "tracksuit_category_views",
            "tracksuit_category_view_details",
            "tracksuit_funnel",
            "tracksuit_funnel_significance",
            "tracksuit_conversion_significance",
            "tracksuit_statements",
            "tracksuit_profile",
        }

    def test_schedule_runs_weekly_on_monday(self) -> None:
        """The check runs at 10:00 UTC on Mondays."""
        schedule = definitions.tracksuit_weekly_schedule
        assert schedule.cron_schedule == "0 10 * * 1"
        assert schedule.execution_timezone == "UTC"
        assert schedule.default_status == env_id.default_schedule_status
        assert schedule.job_name == "tracksuit_ingest"

    def test_names_are_production_safe(self) -> None:
        """Snowflake names have no test or placeholder words."""
        for name in [
            _constants.SCHEMA_NAME,
            _constants.STAGE_NAME,
            *(key.path[-1] for key in ASSET_KEYS),
        ]:
            assert not re.search(r"test|tmp|temp|dummy|sample", name.lower())


class TestSchedule:
    """Tests for the weekly tick."""

    def test_skips_outside_prod(
        self, instance: dagster.DagsterInstance
    ) -> None:
        """A branch deployment would reload every wave on the shared limit."""
        with mock.patch.object(
            definitions.env_id, "environment", env_id.Environment.STG
        ):
            result = definitions.tracksuit_weekly_schedule(_context(instance))
        assert isinstance(result, dagster.SkipReason)
        assert "prod only" in str(result.skip_message)

    def test_skips_while_a_run_is_going(
        self, instance: dagster.DagsterInstance
    ) -> None:
        """Two runs would share the rate limit."""
        skip = dagster.SkipReason("running")
        with (
            mock.patch.object(
                definitions.env_id, "environment", env_id.Environment.PROD
            ),
            mock.patch.object(
                definitions.utils,
                "skip_reason_if_job_running",
                return_value=skip,
            ),
        ):
            assert (
                definitions.tracksuit_weekly_schedule(_context(instance))
                is skip
            )

    @pytest.mark.usefixtures("in_prod")
    def test_skips_when_every_wave_is_loaded(
        self, instance: dagster.DagsterInstance
    ) -> None:
        """The tick requests nothing after the runs load April to October."""
        for wave in WAVES:
            _mark_loaded(instance, wave, ASSET_KEYS)
        with mock.patch.object(definitions, "released_waves") as released:
            result = definitions.tracksuit_weekly_schedule(_context(instance))
        assert isinstance(result, dagster.SkipReason)
        released.assert_not_called()

    @pytest.mark.usefixtures("in_prod")
    def test_requests_only_the_missing_assets_of_the_oldest_wave(
        self, instance: dagster.DagsterInstance
    ) -> None:
        """A wave that failed half-way gets only its missing assets."""
        _mark_loaded(instance, "2026-04-01", ASSET_KEYS)
        _mark_loaded(instance, "2026-05-01", ASSET_KEYS[:2])
        with mock.patch.object(
            definitions, "released_waves", return_value=set(WAVES)
        ) as released:
            result = definitions.tracksuit_weekly_schedule(_context(instance))
        assert result == dagster.RunRequest(
            partition_key="2026-05-01", asset_selection=ASSET_KEYS[2:]
        )
        assert released.call_args.args[1:] == ("2026-05-01", WAVES[-1])

    @pytest.mark.usefixtures("in_prod")
    def test_a_stuck_wave_does_not_stop_later_waves(
        self, instance: dagster.DagsterInstance
    ) -> None:
        """The tick skips a wave that one view never gets."""
        with mock.patch.object(
            definitions, "released_waves", return_value=set(WAVES[1:])
        ):
            result = definitions.tracksuit_weekly_schedule(_context(instance))
        assert result == dagster.RunRequest(
            partition_key="2026-05-01", asset_selection=ASSET_KEYS
        )

    @pytest.mark.usefixtures("in_prod")
    def test_skips_when_no_missing_wave_is_out(
        self, instance: dagster.DagsterInstance
    ) -> None:
        """The next tick tries the waves again."""
        with mock.patch.object(
            definitions, "released_waves", return_value=set()
        ):
            result = definitions.tracksuit_weekly_schedule(_context(instance))
        assert isinstance(result, dagster.SkipReason)
        assert "2026-04-01" in str(result.skip_message)

    @pytest.mark.usefixtures("in_prod")
    def test_a_failed_release_check_fails_the_tick(
        self, instance: dagster.DagsterInstance
    ) -> None:
        """A token or API failure shows as a failed tick, not a quiet skip."""
        with mock.patch.object(
            definitions,
            "released_waves",
            side_effect=_api.TracksuitError("401"),
        ):
            with pytest.raises(_api.TracksuitError):
                definitions.tracksuit_weekly_schedule(_context(instance))


class TestReleasedWaves:
    """Tests for released_waves."""

    @pytest.fixture(name="client")
    def fixture_client(self) -> Iterator[mock.MagicMock]:
        """The Tracksuit client of the check."""
        with (
            mock.patch("sharkninja.tracksuit._api.Client") as mock_class,
            mock.patch.object(definitions.dagster, "EnvVar") as mock_envvar,
        ):
            mock_envvar.return_value.get_value.return_value = "fake-token"
            mock_class.return_value.get.return_value = {
                "items": [{"id": "117463"}, {"id": "117464"}]
            }
            yield mock_class

    def test_waves_that_every_view_has(
        self, client: mock.MagicMock, instance: dagster.DagsterInstance
    ) -> None:
        """A wave counts only when every view has funnel rows for it."""
        client.return_value.fetch.return_value = [
            _funnel(WAVES),
            _funnel(WAVES[:-1]),
        ]
        released = definitions.released_waves(
            _context(instance), WAVES[0], WAVES[-1]
        )
        assert released == set(WAVES[:-1])
        calls = client.return_value.fetch.call_args.args[0]
        assert [call.path for call in calls] == [
            "/category-views/117463/funnel",
            "/category-views/117464/funnel",
        ]
        assert calls[0].params[:2] == [
            ("start_period", "2026-04-01"),
            ("end_period", "2026-10-01"),
        ]
        assert client.return_value.fetch.call_args.kwargs == {"workers": 2}
        assert client.call_args.kwargs == {
            "max_attempts": _constants.PROBE_ATTEMPTS,
            "timeout_seconds": _constants.PROBE_TIMEOUT_SECONDS,
        }

    def test_no_views_fails_the_tick(
        self, client: mock.MagicMock, instance: dagster.DagsterInstance
    ) -> None:
        """No views means lost access, so the tick fails and does not skip."""
        client.return_value.get.return_value = {"items": []}
        with pytest.raises(dagster.Failure, match="no category views"):
            definitions.released_waves(_context(instance), WAVES[0], WAVES[-1])
        client.return_value.fetch.assert_not_called()

    def test_a_view_with_no_rows_means_no_wave(
        self, client: mock.MagicMock, instance: dagster.DagsterInstance
    ) -> None:
        """One view with no rows means that no wave counts as released."""
        client.return_value.fetch.return_value = [_funnel(WAVES), {}]
        assert not definitions.released_waves(
            _context(instance), WAVES[0], WAVES[-1]
        )
