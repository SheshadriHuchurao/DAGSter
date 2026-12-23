"""In this module are tests for the Metro sensors."""

import contextlib
import datetime
import pathlib
from typing import Final, Union
from unittest import mock

import pytest

import dagster
from sharkninja.third_party_logistics import _sftp_automation
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    deliveries,
    loads,
    sensors,
)

_MODULE: Final = "sharkninja.third_party_logistics.families.metro"
_GUARD: Final = f"{_MODULE}.jobs._sftp_automation.skip_reason_if_any_job_runs"
_LIST: Final = f"{_MODULE}.sensors.deliveries.list_deliveries"
_WAS_REQUESTED: Final = (
    "sharkninja.third_party_logistics._sftp_automation.was_requested"
)
_CONNECT: Final = f"{_MODULE}.sensors.deliveries.one_connection"
_TODAY: Final = datetime.date(2026, 6, 15)

_SENSORS: Final = (
    sensors.metro_d2c_cyclecount_migrated,
    sensors.metro_rtl_cyclecount_migrated,
    sensors.metro_inventory_migrated,
)


def _delivery(
    remote_name: str, size: int = 7, mtime: int = 1
) -> deliveries.Delivery:
    """A delivered file as the listing finds it."""
    return deliveries.Delivery(
        deliveries.delivered_name(remote_name),
        pathlib.Path("/archive") / remote_name,
        size,
        mtime,
    )


def _listed(
    delivered: dict[datetime.date, list[deliveries.Delivery]],
) -> contextlib.ExitStack:
    """The SFTP listing stubbed to `delivered`."""
    stack = contextlib.ExitStack()
    stack.enter_context(mock.patch(_CONNECT))
    stack.enter_context(
        mock.patch(
            _LIST,
            return_value=deliveries.Listing(
                delivered,
                frozenset(
                    delivery.key
                    for found in delivered.values()
                    for delivery in found
                ),
            ),
        )
    )
    return stack


def _tick(
    sensor: dagster.SensorDefinition,
    delivered: dict[datetime.date, list[deliveries.Delivery]],
    requested: frozenset[str] = frozenset(),
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """One tick over a stubbed listing, with `requested` run keys used."""
    with mock.patch(_GUARD, return_value=None), _listed(delivered), mock.patch(
        _WAS_REQUESTED, side_effect=lambda _context, key: key in requested
    ):
        result = sensor(
            dagster.build_sensor_context(), multiple_sftp_resource=mock.Mock()
        )
    assert isinstance(result, (dagster.SensorResult, dagster.SkipReason))
    return result


def _requests(
    sensor: dagster.SensorDefinition,
    delivered: dict[datetime.date, list[deliveries.Delivery]],
    requested: frozenset[str] = frozenset(),
) -> list[dagster.RunRequest]:
    """The run requests of one tick over a stubbed listing."""
    result = _tick(sensor, delivered, requested)
    assert isinstance(result, dagster.SensorResult)
    return list(result.run_requests or [])


def test_the_lookback_is_bounded_and_includes_today() -> None:
    """Directories accumulate years of files; history is a backfill."""
    window = sensors.lookback(_TODAY)

    assert window[-1] == _TODAY
    assert window[0] == _TODAY - datetime.timedelta(
        days=metro_constants.SENSOR_LOOKBACK_DAYS
    )


def test_the_lookback_stops_at_the_first_partition() -> None:
    """A date before the partitions would fail the whole tick."""
    start = datetime.date.fromisoformat(metro_constants.PARTITION_START_DATE)

    assert sensors.lookback(start) == [start]


def test_only_delivered_dates_in_the_lookback_are_requested() -> None:
    """Tests an old or a mistyped-year delivery is left to a backfill."""
    today = datetime.datetime.now(tz=datetime.timezone.utc).date()
    recent = today - datetime.timedelta(days=1)
    delivered = {
        date: [_delivery("a.csv")]
        for date in (
            recent,
            datetime.date(2025, 1, 30),
            datetime.date(2425, 1, 7),
        )
    }

    requests = _requests(sensors.metro_rtl_cyclecount_migrated, delivered)

    assert [request.partition_key for request in requests] == [
        recent.isoformat()
    ]


@pytest.mark.parametrize("sensor", _SENSORS)
def test_the_run_key_is_the_partition_and_its_files(
    sensor: dagster.SensorDefinition,
) -> None:
    """Tests the key is the partition plus its files' names, sizes and
    mtimes, not the time the sensor saw them."""
    yesterday = datetime.datetime.now(
        tz=datetime.timezone.utc
    ).date() - datetime.timedelta(days=1)
    files = [_delivery("a.csv")]

    requests = _requests(sensor, {yesterday: files})

    assert [request.partition_key for request in requests] == [
        yesterday.isoformat()
    ]
    assert [request.run_key for request in requests] == [
        f"loading_{sensor.name}__{yesterday.isoformat()}__"
        f"{loads.fingerprint(loads.as_files(files))}"
    ]


def test_one_run_per_tick_starting_with_the_oldest_unrequested_date() -> None:
    """Runs launched in one tick would read the account at once; the guard
    holds the next back until this one ends."""
    sensor = sensors.metro_rtl_cyclecount_migrated
    today = datetime.datetime.now(tz=datetime.timezone.utc).date()
    dates = [today - datetime.timedelta(days=offset) for offset in (3, 2, 1)]
    delivered = {date: [_delivery(f"{date}.csv")] for date in dates}

    first = _requests(sensor, delivered)
    second = _requests(
        sensor, delivered, requested=frozenset({str(first[0].run_key)})
    )

    assert [request.partition_key for request in first] == [
        dates[0].isoformat()
    ]
    assert [request.partition_key for request in second] == [
        dates[1].isoformat()
    ]


def test_every_date_requested_is_a_skip() -> None:
    """Tests a tick with nothing new launches nothing."""
    sensor = sensors.metro_rtl_cyclecount_migrated
    yesterday = datetime.datetime.now(
        tz=datetime.timezone.utc
    ).date() - datetime.timedelta(days=1)
    delivered = {yesterday: [_delivery("a.csv")]}
    key = str(_requests(sensor, delivered)[0].run_key)

    assert isinstance(
        _tick(sensor, delivered, requested=frozenset({key})),
        dagster.SkipReason,
    )


def test_a_new_or_resent_file_runs_the_date_again_but_archiving_does_not() -> (
    None
):
    """The key follows each file's name, size and mtime, not its place."""
    sensor = sensors.metro_rtl_cyclecount_migrated
    yesterday = datetime.datetime.now(
        tz=datetime.timezone.utc
    ).date() - datetime.timedelta(days=1)
    first = _delivery("B#5.csv")

    def key(files: list[deliveries.Delivery]) -> str:
        return str(_requests(sensor, {yesterday: files})[0].run_key)

    assert key([first]) == key([_delivery("B#5-20260615074009.csv")])
    assert (
        len(
            {
                key([first]),
                key([first, _delivery("B#9.csv")]),
                key([_delivery("B#5.csv", size=9, mtime=2)]),
            }
        )
        == 3
    )


@pytest.mark.parametrize("sensor", _SENSORS)
def test_the_sensor_defers_to_a_running_job(
    sensor: dagster.SensorDefinition,
) -> None:
    """Every job on the account reads one SFTP login."""
    skip = dagster.SkipReason(skip_message="already running")
    with mock.patch(_GUARD, return_value=skip), mock.patch(_LIST) as by_date:
        result = sensor(
            dagster.build_sensor_context(), multiple_sftp_resource=mock.Mock()
        )

    assert result == skip
    by_date.assert_not_called()


@pytest.mark.parametrize("sensor", _SENSORS)
def test_the_sensors_are_off_until_turned_on(
    sensor: dagster.SensorDefinition,
) -> None:
    """The source has stopped delivering, so nothing polls it by default."""
    assert sensor.default_status == dagster.DefaultSensorStatus.STOPPED


def test_a_date_whose_run_exists_is_not_requested_again() -> None:
    """Tests the sensor reads the run key tag Dagster records on a run."""
    sensor = sensors.metro_rtl_cyclecount_migrated
    yesterday = datetime.datetime.now(
        tz=datetime.timezone.utc
    ).date() - datetime.timedelta(days=1)
    delivered = {yesterday: [_delivery("a.csv")]}
    key = str(_requests(sensor, delivered)[0].run_key)

    with dagster.instance_for_test() as instance, mock.patch(
        _GUARD, return_value=None
    ), _listed(delivered):
        instance.add_run(
            dagster.DagsterRun(
                job_name="third_party_logistics_metro_rtl_cyclecount_migrated",
                run_id="a-run",
                tags={_sftp_automation.RUN_KEY_TAG: key},
            )
        )
        result = sensor(
            dagster.build_sensor_context(instance=instance),
            multiple_sftp_resource=mock.Mock(),
        )

    assert isinstance(result, dagster.SkipReason)
