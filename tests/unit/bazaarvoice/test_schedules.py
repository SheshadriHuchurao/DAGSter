"""Unit tests for the six daily Bazaarvoice pulls and their run requests."""

import datetime
from typing import Iterator
from unittest import mock

import pytest

import dagster
from sharkninja.bazaarvoice import _constants, definitions, partitions
from sharkninja.bazaarvoice.assets import reviews

_UTC = datetime.UTC
_CA = _constants.REGIONS[2]


def _tick(day: int, hour: int, minute: int) -> datetime.datetime:
    """A tick in November 2026. The 22nd is a Sunday."""
    return datetime.datetime(2026, 11, day, hour, minute, tzinfo=_UTC)


@pytest.fixture(name="repository")
def _repository() -> dagster.RepositoryDefinition:
    """The module's definitions with stand-in resources."""
    stub = dagster.ResourceDefinition.none_resource()
    return dagster.Definitions(
        assets=definitions.all_assets,
        jobs=definitions.all_jobs,
        schedules=definitions.all_schedules,
        resources={"new_s3_resource": stub, "snowflake": stub},
    ).get_repository_def()


@pytest.fixture(name="instance")
def _instance() -> Iterator[dagster.DagsterInstance]:
    """An empty Dagster instance, so no run is in progress."""
    with dagster.instance_for_test() as instance:
        yield instance


class TestRunRequestForTick:
    """Tests for the partition and mode of each tick."""

    @pytest.mark.parametrize(
        ("tick", "partition_key", "mode"),
        [
            (_tick(23, 0, 15), "2026-11-22", "check"),
            (_tick(23, 5, 0), "2026-11-22", "check"),
            (_tick(23, 11, 15), "2026-11-23", "check"),
            (_tick(23, 14, 15), "2026-11-23", "check"),
            (_tick(23, 17, 15), "2026-11-23", "check"),
            (_tick(23, 20, 15), "2026-11-23", "check"),
            (_tick(22, 5, 0), "2026-11-21", "full"),
            (_tick(22, 5, 30), "2026-11-21", "full"),
            (_tick(22, 0, 15), "2026-11-21", "check"),
            (_tick(22, 11, 15), "2026-11-22", "check"),
            (_tick(21, 5, 0), "2026-11-20", "check"),
        ],
    )
    def test_partition_and_mode(
        self, tick: datetime.datetime, partition_key: str, mode: str
    ) -> None:
        """Night pulls close yesterday. Sunday 05:00 checks every page."""
        request = definitions.run_request_for_tick(_CA, tick)

        assert request.partition_key == partition_key
        assert request.tags[_constants.MODE_TAG] == mode

    def test_a_tick_in_another_zone_is_read_in_utc(self) -> None:
        """Sunday 00:00 in New York is Sunday 05:00 UTC, the full check. The
        UTC hour selects the mode, so the local hour 0 gives no check."""
        new_york = datetime.timezone(datetime.timedelta(hours=-5))
        tick = datetime.datetime(2026, 11, 22, 0, 0, tzinfo=new_york)

        request = definitions.run_request_for_tick(_CA, tick)

        assert request.partition_key == "2026-11-21"
        assert request.tags[_constants.MODE_TAG] == "full"

    def test_two_ticks_on_one_partition_have_different_run_keys(
        self,
    ) -> None:
        """Dagster drops a second request that has the same run key."""
        keys = {
            definitions.run_request_for_tick(_CA, _tick(23, hour, 15)).run_key
            for hour in (11, 14, 17, 20)
        }

        assert len(keys) == 4

    def test_config_is_keyed_by_the_region_asset(self) -> None:
        """The asset reads the mode from its own op config."""
        request = definitions.run_request_for_tick(_CA, _tick(22, 5, 20))

        assert request.run_config["ops"] == {
            _CA.asset_name: {"config": {"mode": "full"}}
        }

    def test_a_scheduled_run_has_a_time_limit(self) -> None:
        """A hung run cannot block every later tick."""
        request = definitions.run_request_for_tick(_CA, _tick(23, 11, 15))

        assert request.tags[_constants.MAX_RUNTIME_TAG] == str(
            _constants.SCHEDULED_RUN_MAX_SECONDS
        )


class TestScheduleTick:
    """Tests that evaluate a real schedule tick."""

    def test_a_tick_requests_a_valid_run(
        self,
        repository: dagster.RepositoryDefinition,
        instance: dagster.DagsterInstance,
    ) -> None:
        """The request passes the job's config schema."""
        schedule = repository.get_schedule_def(
            "bazaarvoice_reviews_ca_schedule"
        )
        context = dagster.build_schedule_context(
            scheduled_execution_time=_tick(22, 5, 20),
            instance=instance,
            repository_def=repository,
        )

        result = schedule.evaluate_tick(context)

        assert result.run_requests is not None
        request = result.run_requests[0]
        assert request.partition_key == "2026-11-21"
        job = repository.get_job("bazaarvoice_reviews_ca")
        assert dagster.validate_run_config(job, request.run_config)

    def test_a_tick_skips_while_a_run_is_in_progress(
        self,
        repository: dagster.RepositoryDefinition,
        instance: dagster.DagsterInstance,
    ) -> None:
        """Two runs of one region would pace the same key twice."""
        schedule = repository.get_schedule_def(
            "bazaarvoice_reviews_ca_schedule"
        )
        context = dagster.build_schedule_context(
            scheduled_execution_time=_tick(22, 11, 35),
            instance=instance,
            repository_def=repository,
        )
        with mock.patch.object(
            definitions.utils,
            "skip_reason_if_job_running",
            return_value=dagster.SkipReason("running"),
        ) as mock_skip:
            result = schedule.evaluate_tick(context)

        assert not result.run_requests
        assert mock_skip.call_args.args[1] == "bazaarvoice_reviews_ca"


class TestPartitions:
    """Tests for the partition that the daytime pulls load."""

    def test_today_has_a_partition(self) -> None:
        """The daytime pulls load today's partition."""
        now = datetime.datetime(2026, 11, 23, 11, 15, tzinfo=_UTC)

        keys = partitions.daily_partitions_def.get_partition_keys(
            current_time=now
        )

        assert keys[-1] == "2026-11-23"


def test_a_run_without_a_schedule_is_incremental() -> None:
    """A backfill or a manual run never flags a row."""
    assert reviews.ReviewsConfig().mode == "incremental"
