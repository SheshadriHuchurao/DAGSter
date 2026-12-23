"""In this module are tests for the Metro backstop schedules."""

import datetime
import pathlib
from typing import Final, Union
from unittest import mock

import pytest

import dagster
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    deliveries,
    loads,
    schedules,
)

_MODULE: Final = "sharkninja.third_party_logistics.families.metro"
_GUARD: Final = f"{_MODULE}.jobs._sftp_automation.skip_reason_if_any_job_runs"
_DELIVERED: Final = f"{_MODULE}.schedules.sensors.delivered_files"
_LOADED: Final = f"{_MODULE}.schedules.loads.loaded_files"

_TICK: Final = datetime.datetime(
    2026, 6, 15, 17, 0, tzinfo=datetime.timezone.utc
)
_FILE: Final = deliveries.Delivery(
    "a.csv", pathlib.Path("/archive/a-1.csv"), 7, 1
)
_RECORD: Final = ("a.csv", 7, 1)

_SCHEDULES: Final = (
    (
        schedules.metro_d2c_cyclecount_migrated_additional_schedule,
        metro_constants.D2C_CYCLECOUNT_CONFIG,
    ),
    (
        schedules.metro_rtl_cyclecount_migrated_additional_schedule,
        metro_constants.RTL_CYCLECOUNT_CONFIG,
    ),
    (
        schedules.metro_inventory_migrated_additional_schedule,
        metro_constants.INVENTORY_CONFIG,
    ),
)


def _run(
    schedule: dagster.ScheduleDefinition,
    *,
    delivered: dict[datetime.date, list[deliveries.Delivery]],
    loaded: Union[dict[str, loads.Files], None] = None,
    present: frozenset[str] = frozenset({"a.csv", "b.csv"}),
    skip: Union[dagster.SkipReason, None] = None,
) -> Union[list[dagster.RunRequest], dagster.SkipReason]:
    """The schedule's result with SFTP, the instance and the guard stubbed."""
    files = {
        date.isoformat(): loads.as_files(found)
        for date, found in delivered.items()
    }
    with dagster.instance_for_test() as instance, mock.patch(
        _GUARD, return_value=skip
    ), mock.patch(_DELIVERED, return_value=(files, present)), mock.patch(
        _LOADED,
        side_effect=lambda _i, _n, key: (loaded or {}).get(key, {}),
    ):
        context = dagster.build_schedule_context(
            instance=instance, scheduled_execution_time=_TICK
        )
        result = schedule(context, multiple_sftp_resource=mock.Mock())
    assert isinstance(result, (list, dagster.SkipReason))
    return result


@pytest.mark.parametrize(("schedule", "_config"), _SCHEDULES)
def test_the_backstop_covers_the_whole_sensor_lookback(
    schedule: dagster.ScheduleDefinition,
    _config: metro_constants.MetroReportConfig,
) -> None:
    """Every date a sensor could have requested is retried."""
    oldest = _TICK.date() - datetime.timedelta(
        days=metro_constants.SENSOR_LOOKBACK_DAYS
    )
    too_old = oldest - datetime.timedelta(days=1)

    result = _run(
        schedule,
        delivered={date: [_FILE] for date in (too_old, oldest, _TICK.date())},
    )

    assert isinstance(result, list)
    assert [request.partition_key for request in result] == [
        oldest.isoformat(),
        _TICK.date().isoformat(),
    ]


@pytest.mark.parametrize(("schedule", "_config"), _SCHEDULES)
def test_the_backstop_skips_a_partition_loaded_as_delivered(
    schedule: dagster.ScheduleDefinition,
    _config: metro_constants.MetroReportConfig,
) -> None:
    """A loaded partition is retried only when its files changed."""
    late = deliveries.Delivery("b.csv", pathlib.Path("/archive/b-1.csv"))
    result = _run(
        schedule,
        delivered={
            datetime.date(2026, 6, 12): [_FILE],
            datetime.date(2026, 6, 13): [_FILE],
            datetime.date(2026, 6, 14): [_FILE, late],
        },
        loaded={
            "2026-06-13": {"a.csv": _RECORD},
            "2026-06-14": {"a.csv": _RECORD},
        },
    )

    assert isinstance(result, list)
    assert [request.partition_key for request in result] == [
        "2026-06-12",
        "2026-06-14",
    ]
    assert all("2026-06-15" in str(request.run_key) for request in result)


@pytest.mark.parametrize(("schedule", "_config"), _SCHEDULES)
def test_the_backstop_reruns_a_date_whose_loaded_file_vanished(
    schedule: dagster.ScheduleDefinition,
    _config: metro_constants.MetroReportConfig,
) -> None:
    """Its failing check stays visible, but a file still being written, or
    unchanged, is no reason to run."""
    result = _run(
        schedule,
        delivered={datetime.date(2026, 6, 13): [_FILE]},
        loaded={
            "2026-06-12": {"gone.csv": ("gone.csv", 1, 1)},
            "2026-06-13": {"a.csv": _RECORD, "b.csv": ("b.csv", 1, 1)},
        },
    )

    assert isinstance(result, list)
    assert [request.partition_key for request in result] == ["2026-06-12"]


@pytest.mark.parametrize(("schedule", "_config"), _SCHEDULES)
def test_an_empty_listing_does_not_orphan_every_partition(
    schedule: dagster.ScheduleDefinition,
    _config: metro_constants.MetroReportConfig,
) -> None:
    """Tests an empty listing requests no run rather than one per date."""
    result = _run(
        schedule,
        delivered={},
        loaded={
            "2026-06-12": {"a.csv": _RECORD},
            "2026-06-13": {"a.csv": _RECORD},
            "2026-06-14": {"a.csv": _RECORD},
        },
        present=frozenset(),
    )

    assert isinstance(result, dagster.SkipReason)


@pytest.mark.parametrize(("schedule", "config"), _SCHEDULES)
def test_the_backstop_skips_when_everything_is_loaded(
    schedule: dagster.ScheduleDefinition,
    config: metro_constants.MetroReportConfig,
) -> None:
    """Nothing to recover is a skip, not a failing run."""
    result = _run(schedule, delivered={})

    assert isinstance(result, dagster.SkipReason)
    assert str(result.skip_message) == (
        f"Every {config.identifier} partition from 2026-06-08 to 2026-06-15 "
        "is loaded as delivered"
    )


@pytest.mark.parametrize(("schedule", "_config"), _SCHEDULES)
def test_the_backstop_defers_to_a_running_job(
    schedule: dagster.ScheduleDefinition,
    _config: metro_constants.MetroReportConfig,
) -> None:
    """Every job on the account reads one SFTP login."""
    skip = dagster.SkipReason(skip_message="already running")

    assert _run(schedule, delivered={}, skip=skip) == skip


@pytest.mark.parametrize(("schedule", "_config"), _SCHEDULES)
def test_the_backstop_runs_on_utc(
    schedule: dagster.ScheduleDefinition,
    _config: metro_constants.MetroReportConfig,
) -> None:
    """Its tick date must agree with the sensors' UTC "today"."""
    assert schedule.execution_timezone == "UTC"


@pytest.mark.parametrize(("schedule", "_config"), _SCHEDULES)
def test_the_backstops_are_off_until_turned_on(
    schedule: dagster.ScheduleDefinition,
    _config: metro_constants.MetroReportConfig,
) -> None:
    """The source has stopped delivering, so nothing polls it by default."""
    assert schedule.default_status == dagster.DefaultScheduleStatus.STOPPED
