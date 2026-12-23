"""In this module are tests for the Universal backstop schedules."""

import datetime
import pathlib
from typing import Final, Union
from unittest import mock

import pytest

import dagster
from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)
from sharkninja.third_party_logistics.families.universal import (
    deliveries,
    schedules,
)

_MODULE: Final = "sharkninja.third_party_logistics.families.universal"
_GUARD: Final = f"{_MODULE}.jobs._sftp_automation.skip_reason_if_any_job_runs"
_BY_DATE: Final = f"{_MODULE}.schedules.deliveries.deliveries_by_date"
_LOADED: Final = f"{_MODULE}.schedules.loaded_digest"
_TICK: Final = datetime.datetime(
    2026, 9, 28, 17, 0, tzinfo=datetime.timezone.utc
)
_SCHEDULES: Final = (
    schedules.universal_inventory_migrated_additional_schedule,
    schedules.universal_cyclecount_migrated_additional_schedule,
)


def _file(name: str) -> deliveries.Delivery:
    """A delivered file stand-in."""
    return deliveries.Delivery(name, 1, 1, pathlib.Path(f"/{name}"))


def _run(
    schedule: dagster.ScheduleDefinition,
    *,
    delivered: dict[datetime.date, list[deliveries.Delivery]],
    loaded: dict[str, str] | None = None,
    skip: Union[dagster.SkipReason, None] = None,
    tick: datetime.datetime = _TICK,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """The schedule's result with SFTP, the instance and the guard stubbed."""
    context = dagster.build_schedule_context(scheduled_execution_time=tick)
    with mock.patch(_GUARD, return_value=skip), mock.patch(
        _BY_DATE, return_value=delivered
    ), mock.patch(
        _LOADED,
        side_effect=lambda _c, _i, key: (loaded or {}).get(key),
    ):
        result = schedule(context, multiple_sftp_resource=mock.Mock())
    assert isinstance(result, (list, dagster.SkipReason))
    return result


@pytest.mark.parametrize("schedule", _SCHEDULES)
def test_the_backstop_requests_dates_not_loaded_as_delivered(
    schedule: dagster.ScheduleDefinition,
) -> None:
    """A failed date, and one that gained a file, are both re-requested."""
    same = [_file("a.csv")]
    grown = [_file("b.csv"), _file("c.csv")]
    result = _run(
        schedule,
        delivered={
            datetime.date(2026, 9, 24): [_file("x.csv")],
            datetime.date(2026, 9, 25): same,
            datetime.date(2026, 9, 26): grown,
        },
        loaded={
            "2026-09-25": deliveries.files_digest(same),
            "2026-09-26": deliveries.files_digest(grown[:1]),
        },
    )

    assert isinstance(result, list)
    assert [request.partition_key for request in result] == [
        "2026-09-24",
        "2026-09-26",
    ]
    assert all("2026-09-28" in str(request.run_key) for request in result)


@pytest.mark.parametrize("schedule", _SCHEDULES)
def test_no_failed_partition_ages_out_unrecovered(
    schedule: dagster.ScheduleDefinition,
) -> None:
    """Tests four consecutive failed delivery days are all re-requested on
    every tick while they stay in the window."""
    failed = {
        datetime.date(2026, 9, day): [_file(f"{day}.csv")]
        for day in range(20, 24)
    }

    for day in range(24, 28):
        tick = datetime.datetime(
            2026, 9, day, 17, 0, tzinfo=datetime.timezone.utc
        )
        result = _run(schedule, delivered=failed, tick=tick)

        assert isinstance(result, list)
        assert [request.partition_key for request in result] == [
            date.isoformat() for date in sorted(failed)
        ]


@pytest.mark.parametrize("schedule", _SCHEDULES)
def test_the_backstop_skips_when_everything_is_loaded(
    schedule: dagster.ScheduleDefinition,
) -> None:
    """Nothing to recover is a skip, not a failing run."""
    files = [_file("a.csv")]
    result = _run(
        schedule,
        delivered={datetime.date(2026, 9, 25): files},
        loaded={"2026-09-25": deliveries.files_digest(files)},
    )

    assert isinstance(result, dagster.SkipReason)
    assert "universal_" in str(result.skip_message)


@pytest.mark.parametrize("schedule", _SCHEDULES)
def test_the_backstop_defers_to_a_running_job(
    schedule: dagster.ScheduleDefinition,
) -> None:
    """Every family on the caftp account waits for the others."""
    skip = dagster.SkipReason(skip_message="already running")

    assert _run(schedule, delivered={}, skip=skip) == skip


def test_the_loaded_digest_is_read_from_the_last_materialization() -> None:
    """The backstop compares against what the table last loaded."""
    record = mock.Mock()
    record.asset_materialization.metadata = {
        universal_constants.FILES_DIGEST: dagster.TextMetadataValue("abc123")
    }
    context = mock.Mock()
    context.instance.fetch_materializations.return_value.records = [record]

    assert schedules.loaded_digest(context, "report", "2026-09-25") == "abc123"

    context.instance.fetch_materializations.return_value.records = []
    assert schedules.loaded_digest(context, "report", "2026-09-25") is None
