"""Unit tests for sharkninja.nubimetrics.definitions.

One job and one schedule for all five markets, the schedule's enablement, and
the daily-against-monthly cadence: the vendor aggregates by month, so a run
requests months, but it runs daily because the open month keeps changing.
"""

import importlib
from typing import cast
from unittest import mock

import dagster
from sharkninja.common import env_id
from sharkninja.nubimetrics import _api, _constants, definitions
from sharkninja.nubimetrics.assets import sites


class TestAssets:
    """What the module exposes to the root definitions."""

    def test_five_assets_per_market(self) -> None:
        """Three entitlement assets and two listings assets, per market."""
        assert len(definitions.all_assets) == 5 * len(_constants.SITES)

    def test_all_asset_keys_are_unique(self) -> None:
        """A collision would silently merge two markets' chains."""
        keys = [
            key.to_user_string()
            for asset in definitions.all_assets
            for key in asset.keys
        ]
        assert len(keys) == len(set(keys))

    def test_every_market_is_represented(self) -> None:
        """No market is left out of the definitions."""
        keys = {
            key.to_user_string()
            for asset in definitions.all_assets
            for key in asset.keys
        }
        for site in _constants.SITES:
            assert f"nubimetrics_{site.asset_prefix}_categories" in keys
            assert (
                f"nubimetrics_{site.asset_prefix}_sales_listings_file_s3"
                in keys
            )


class TestJobs:
    """One job over all five markets.

    The markets are independent subgraphs, so the executor still runs them in
    parallel inside the single run; keeping them as separate assets is what
    preserves per-market retry and names a failing market in the UI. The
    trade-off is blast radius: a failing market marks the whole run failed,
    though the other four markets' assets still materialize.
    """

    def test_there_is_exactly_one_job(self) -> None:
        """One job, not one per market."""
        assert len(definitions.all_jobs) == 1

    def test_the_job_is_domain_named(self) -> None:
        """common.utils.define_asset_job gives the standard name shape."""
        assert definitions.all_jobs[0].name == "nubimetrics_ingest"

    def test_the_job_covers_every_market(self) -> None:
        """No market is left out of the single job."""
        selection = definitions.all_jobs[0].selection
        keys = {
            key.to_user_string()
            for key in selection.resolve(list(definitions.all_assets))
        }
        assert len(keys) == len(definitions.all_assets)
        for site in _constants.SITES:
            assert f"nubimetrics_{site.asset_prefix}_categories" in keys

    def test_markets_share_no_dependencies(self) -> None:
        """What lets one job still run the five markets concurrently."""
        by_prefix = {}
        for asset in definitions.all_assets:
            for key in asset.keys:
                by_prefix[key.to_user_string()] = asset
        for asset in definitions.all_assets:
            for key, deps in asset.asset_deps.items():
                own = key.to_user_string().split("_")[1]
                for dep in deps:
                    assert dep.to_user_string().split("_")[1] == own


class TestSchedules:
    """One daily schedule, with no partition to select."""

    def test_there_is_exactly_one_schedule(self) -> None:
        """One job means one schedule to reason about."""
        assert len(definitions.all_schedules) == 1

    def test_it_runs_daily_at_the_configured_time(self) -> None:
        """Daily, because the vendor republishes the open month each day."""
        minute, hour, *rest = str(
            definitions.all_schedules[0].cron_schedule
        ).split()
        assert hour == str(_constants.SCHEDULE_BASE_HOUR_UTC)
        assert minute == str(_constants.SCHEDULE_MINUTE)
        assert rest == ["*", "*", "*"]

    def test_the_name_follows_its_job(self) -> None:
        """A schedule is findable from the job it drives."""
        assert (
            definitions.all_schedules[0].name
            == f"{definitions.all_jobs[0].name}_schedule"
        )

    def test_it_executes_in_the_configured_timezone(self) -> None:
        """The cron hour means nothing without one."""
        assert (
            definitions.all_schedules[0].execution_timezone
            == _constants.SCHEDULE_TIMEZONE
        )

    def test_it_is_a_plain_schedule_definition(self) -> None:
        """Nothing for it to compute: the assets derive their own months.

        A partitioned schedule had to pick partitions and pass them through
        RunRequests. Unpartitioned, the months come from the clock inside the
        assets, so the schedule is just a cron.
        """
        assert isinstance(
            definitions.all_schedules[0], dagster.ScheduleDefinition
        )


class TestBudgetCoversBothMonths:
    """One run now fetches both months, so the budget must hold both.

    Previously a partitioned schedule yielded one run per month and the
    ceiling had to cover two runs. A single run covers both, so the same
    ceiling now has to fit twice the work - which it does with room to spare:
    the largest market measured 350 calls for one month.
    """

    def test_one_market_fits_the_ceiling(self) -> None:
        """Two months of the largest market observed, against the ceiling."""
        largest_month_calls = 350
        assert largest_month_calls * 2 < _constants.MAX_CALLS_PER_LISTINGS_RUN

    def test_all_markets_fit_the_daily_cap(self) -> None:
        """Five markets at their ceilings, plus the categories calls."""
        per_market = (
            _constants.MAX_CALLS_PER_LISTINGS_RUN
            + _constants.MAX_CALLS_PER_CATEGORIES_RUN
        )
        committed = per_market * len(_constants.SITES)
        assert committed <= _constants.MAX_DAILY_API_CALLS

    def test_the_cap_keeps_headroom(self) -> None:
        """Room for retries and an ad-hoc run on the same day."""
        per_market = (
            _constants.MAX_CALLS_PER_LISTINGS_RUN
            + _constants.MAX_CALLS_PER_CATEGORIES_RUN
        )
        committed = per_market * len(_constants.SITES)
        assert committed <= _constants.MAX_DAILY_API_CALLS * 0.9


class TestScheduleStatusFollowsTheEnvironment:
    """The schedule follows env_id, with SCHEDULES_ENABLED as the override.

    The flag existed to keep a never-run module switched off; all five markets
    have since been materialized end to end, so it is open and env_id decides.
    Locally that resolves to STOPPED, because env_id maps DEV to STOPPED -
    which is why these tests flip env_id rather than reading the value here
    and calling it proof.
    """

    @staticmethod
    def _status_with(
        *, gate: bool, env_status: dagster.DefaultScheduleStatus
    ) -> dagster.DefaultScheduleStatus:
        """The schedule's default_status under the given gate and environment.

        The restoring reload sits OUTSIDE both patches on purpose. An earlier
        version put it in the finally inside them, so it re-imported with the
        values still forced and restored nothing - the module only landed back
        on its real state by luck of the next test's own reload.
        """
        try:
            with mock.patch.object(_constants, "SCHEDULES_ENABLED", gate):
                with mock.patch.object(
                    env_id, "default_schedule_status", env_status
                ):
                    reloaded = importlib.reload(definitions)
                    return cast(
                        dagster.DefaultScheduleStatus,
                        reloaded.all_schedules[0].default_status,
                    )
        finally:
            # Outside the patches, so the module is rebuilt from the real
            # constants. Reloading also rebuilds all 25 AssetsDefinition
            # objects, so leaving a patched module in place would give a later
            # test two definitions for the same asset keys.
            importlib.reload(definitions)

    def test_the_gate_is_open(self) -> None:
        """Closed only for a module that has never run."""
        assert _constants.SCHEDULES_ENABLED is True

    def test_env_id_decides_when_the_gate_is_open(self) -> None:
        """With the gate open, a RUNNING environment gets a running schedule."""
        assert (
            self._status_with(
                gate=True, env_status=dagster.DefaultScheduleStatus.RUNNING
            )
            == dagster.DefaultScheduleStatus.RUNNING
        )

    def test_closing_the_gate_forces_stopped(self) -> None:
        """The override still works, whatever env_id says.

        Asserted by flipping both: a substring check on the source would pass
        identically with the condition inverted, which is how an earlier
        version of this test could have missed schedules shipping RUNNING.
        """
        assert (
            self._status_with(
                gate=False, env_status=dagster.DefaultScheduleStatus.RUNNING
            )
            == dagster.DefaultScheduleStatus.STOPPED
        )

    def test_dev_is_stopped_regardless(self) -> None:
        """Local runs never start a schedule by accident."""
        assert (
            self._status_with(
                gate=True, env_status=dagster.DefaultScheduleStatus.STOPPED
            )
            == dagster.DefaultScheduleStatus.STOPPED
        )

    def test_the_module_is_restored_after_reloading(self) -> None:
        """The reload dance must not leave a patched module behind."""
        self._status_with(
            gate=False, env_status=dagster.DefaultScheduleStatus.RUNNING
        )
        assert _constants.SCHEDULES_ENABLED is True
        assert len(definitions.all_assets) == 5 * len(_constants.SITES)

    def test_no_concurrency_key_tag(self) -> None:
        """ScheduleDefinition rejects the reserved prefix, and none is needed.

        The tag existed to stop the two runs a partitioned schedule yielded
        per day from overlapping. One run now covers both months, and a single
        daily run cannot overlap itself when a run takes under an hour.
        """
        tags = definitions.all_schedules[0].tags or {}
        assert not any(key.startswith("dagster/") for key in tags)


class TestTheScheduleNeedsNoConfig:
    """The daily schedule supplies no run config, so config must be optional.

    The listings assets take an optional month range. Every field has a
    default, so a run with no config resolves its months from the clock. A
    field losing its default would make the nightly run fail at launch while
    the assets still looked fine in the UI, so it is asserted rather than
    assumed.
    """

    def test_the_config_constructs_with_no_arguments(self) -> None:
        """What Dagster does for a run that passes no config for the op."""
        config = sites.SalesListingsConfig()
        assert config.start_month == ""
        assert config.end_month == ""

    def test_an_unconfigured_run_takes_the_clock_months(self) -> None:
        """No range configured means the clock decides, as the schedule needs."""
        months = sites.resolve_months(
            sites.SalesListingsConfig(), mock.MagicMock()
        )
        assert months == _api.months_to_fetch()
