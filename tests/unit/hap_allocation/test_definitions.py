"""Unit tests for the HAP allocation Dagster definitions."""

from unittest import mock

import pytest

import dagster
from sharkninja.common import env_id
from sharkninja.hap_allocation import _constants, definitions


class TestHapAllocationDefinitions:
    """Tests for the HAP allocation Dagster definitions wiring."""

    def test_defs_object_exists(self) -> None:
        """The module exposes a valid Definitions object."""
        assert isinstance(definitions.defs, dagster.Definitions)

    def test_single_asset_in_group(self) -> None:
        """One asset, in the HAP allocation group."""
        hap_keys = {
            key.path[-1]
            for asset in definitions.all_assets
            for key in asset.keys
        }
        hap_groups = {
            group
            for asset in definitions.all_assets
            for group in asset.group_names_by_key.values()
        }
        assert hap_keys == {"hap_allocation_forecast"}
        assert hap_groups == {_constants.GROUP_NAME}

    def test_asset_runs_in_its_pool(self) -> None:
        """Manual runs are serialized by the pool, not only by the schedule."""
        pools = {
            pool
            for asset in definitions.all_assets
            for pool in asset.node_def.pools
        }
        assert pools == {_constants.POOL}

    def test_job_covers_the_asset(self) -> None:
        """A single domain-prefixed job selects the asset."""
        assert len(definitions.all_jobs) == 1
        hap_job = definitions.all_jobs[0]
        assert hap_job.name.startswith(str(_constants.DOMAIN))
        assert hap_job.selection.resolve(definitions.all_assets) == {
            key for asset in definitions.all_assets for key in asset.keys
        }

    def test_schedule_runs_every_two_hours(self) -> None:
        """The schedule fires every second hour, gated by environment."""
        assert len(definitions.all_schedules) == 1
        hap_schedule = definitions.all_schedules[0]
        assert hap_schedule.cron_schedule == "30 */2 * * *"
        assert hap_schedule.execution_timezone == _constants.CRON_TIMEZONE
        assert hap_schedule.default_status == env_id.default_schedule_status

    @pytest.mark.parametrize(
        ("active_runs", "expected"),
        [([], dagster.RunRequest), (["run"], dagster.SkipReason)],
        ids=["idle", "busy"],
    )
    def test_schedule_never_overlaps_a_run(
        self, active_runs: list[str], expected: type
    ) -> None:
        """A tick is skipped while a run of the job is still in progress."""
        hap_schedule = definitions.all_schedules[0]
        with (
            dagster.DagsterInstance.local_temp() as instance,
            mock.patch.object(
                dagster.DagsterInstance, "get_runs", return_value=active_runs
            ) as get_runs,
            dagster.build_schedule_context(instance=instance) as context,
        ):
            tick = hap_schedule(context)

        assert isinstance(tick, expected)
        assert get_runs.call_args.kwargs["filters"].job_name == (
            definitions.all_jobs[0].name
        )
