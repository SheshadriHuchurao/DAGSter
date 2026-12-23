"""In this module are tests for the Motivational backstop schedules."""

import datetime
from typing import Final, Union
from unittest import mock

import pytest

import dagster
from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)
from sharkninja.third_party_logistics.families.motivational import (
    partitions,
    schedules,
)

_MODULE: Final = "sharkninja.third_party_logistics.families.motivational"
_GUARD: Final = f"{_MODULE}.jobs._sftp_automation.skip_reason_if_any_job_runs"
_DATES: Final = f"{_MODULE}.schedules.deliveries.delivered_dates"
_UNLOADED: Final = (
    f"{_MODULE}.schedules._sftp_automation.unloaded_partition_keys"
)

_TICK: Final = datetime.datetime(
    2026, 9, 10, 16, 0, tzinfo=datetime.timezone.utc
)

_SCHEDULES: Final = (
    (
        schedules.motivational_cyclecount_migrated_additional_schedule,
        motivational_constants.CYCLECOUNT_CONFIG,
    ),
    (
        schedules.motivational_inventory_migrated_additional_schedule,
        motivational_constants.INVENTORY_CONFIG,
    ),
)


def _run(
    schedule: dagster.ScheduleDefinition,
    *,
    delivered: set[datetime.date],
    loaded: frozenset[str] = frozenset(),
    skip: Union[dagster.SkipReason, None] = None,
    tick: datetime.datetime = _TICK,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """The schedule's result with SFTP, the instance and the guard stubbed."""
    context = dagster.build_schedule_context(scheduled_execution_time=tick)
    with mock.patch(_GUARD, return_value=skip), mock.patch(
        _DATES, return_value=delivered
    ), mock.patch(
        _UNLOADED,
        side_effect=lambda _c, _i, keys: [k for k in keys if k not in loaded],
    ):
        result = schedule(context, multiple_sftp_resource=mock.Mock())
    assert isinstance(result, (list, dagster.SkipReason))
    return result


def _requested(result: list[dagster.RunRequest]) -> set[tuple[str, str]]:
    """The (date, merchant) pairs a result requests."""
    return {
        (
            request.partition_key.keys_by_dimension[
                motivational_constants.DATE
            ],
            request.partition_key.keys_by_dimension[
                motivational_constants.MERCHANT_ID
            ],
        )
        for request in result
        if isinstance(request.partition_key, dagster.MultiPartitionKey)
    }


@pytest.mark.parametrize(("schedule", "config"), _SCHEDULES)
def test_the_backstop_requests_yesterday_for_every_merchant(
    schedule: dagster.ScheduleDefinition,
    config: motivational_constants.MotivationalReportConfig,
) -> None:
    """A file named for the 9th lands on the 10th, so the tick's own date
    has nothing yet."""
    result = _run(
        schedule,
        delivered={datetime.date(2026, 9, 9), datetime.date(2026, 9, 10)},
    )

    assert isinstance(result, list)
    assert _requested(result) == {
        ("2026-09-09", merchant_id)
        for merchant_id in config.merchants.accepted
    }


@pytest.mark.parametrize(("schedule", "config"), _SCHEDULES)
def test_no_failed_partition_ages_out_unrecovered(
    schedule: dagster.ScheduleDefinition,
    config: motivational_constants.MotivationalReportConfig,
) -> None:
    """Tests four failed delivery days for both merchants are all re-requested
    on every tick while they stay in the window, and on the last tick before
    the oldest leaves it."""
    failed = {datetime.date(2026, 9, day) for day in range(3, 7)}
    stale = {
        (date.isoformat(), merchant_id)
        for date in failed
        for merchant_id in config.merchants.accepted
    }

    for day in range(7, 11):
        tick = datetime.datetime(
            2026, 9, day, 16, 0, tzinfo=datetime.timezone.utc
        )
        result = _run(schedule, delivered=failed, tick=tick)

        assert isinstance(result, list)
        assert _requested(result) == stale


@pytest.mark.parametrize(("schedule", "config"), _SCHEDULES)
def test_the_backstop_retries_an_older_unloaded_partition(
    schedule: dagster.ScheduleDefinition,
    config: motivational_constants.MotivationalReportConfig,
) -> None:
    """A partition that failed earlier in the lookback is re-requested."""
    loaded = frozenset(
        str(partitions.partition_key(datetime.date(2026, 9, 9), merchant_id))
        for merchant_id in config.merchants.accepted
    )

    result = _run(
        schedule,
        delivered={datetime.date(2026, 9, 5), datetime.date(2026, 9, 9)},
        loaded=loaded,
    )

    assert isinstance(result, list)
    assert {date for date, _ in _requested(result)} == {"2026-09-05"}
    assert all("2026-09-10" in str(request.run_key) for request in result)


@pytest.mark.parametrize(("schedule", "config"), _SCHEDULES)
def test_the_backstop_skips_when_nothing_is_unloaded(
    schedule: dagster.ScheduleDefinition,
    config: motivational_constants.MotivationalReportConfig,
) -> None:
    """Nothing to recover is a skip, not a failing run."""
    result = _run(schedule, delivered=set())

    assert isinstance(result, dagster.SkipReason)
    assert config.identifier in str(result.skip_message)


@pytest.mark.parametrize(("schedule", "_config"), _SCHEDULES)
def test_the_backstop_defers_to_a_running_job(
    schedule: dagster.ScheduleDefinition,
    _config: motivational_constants.MotivationalReportConfig,
) -> None:
    """Both reports read one account, so they must not overlap."""
    skip = dagster.SkipReason(skip_message="already running")

    assert _run(schedule, delivered=set(), skip=skip) == skip
