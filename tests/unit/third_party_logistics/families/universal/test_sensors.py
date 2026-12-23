"""In this module are tests for the Universal sensors."""

import datetime
import pathlib
from typing import Final
from unittest import mock

import dagster
from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)
from sharkninja.third_party_logistics.families.universal import (
    deliveries,
    sensors,
)

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_MODULE: Final = "sharkninja.third_party_logistics.families.universal"
_GUARD: Final = f"{_MODULE}.jobs._sftp_automation.skip_reason_if_any_job_runs"
_BY_DATE: Final = f"{_MODULE}.sensors.deliveries.deliveries_by_date"
_TODAY: Final = datetime.datetime.now(tz=datetime.timezone.utc).date()


def test_the_sensor_window_is_bounded() -> None:
    """The archive reaches back to 2016; history is a backfill."""
    # Captured first, so a UTC midnight between the calls can only shorten
    # the measured window.
    today = datetime.datetime.now(tz=datetime.timezone.utc).date()
    earliest = sensors.earliest_date_a_tick_considers()

    assert earliest >= datetime.date.fromisoformat(
        universal_constants.PARTITION_START_DATE
    )
    assert (today - earliest).days <= universal_constants.SENSOR_LOOKBACK_DAYS


def _run_keys(files: list[deliveries.Delivery]) -> list[str]:
    """The run keys the cycle count sensor requests for today's files."""
    with dagster.DagsterInstance.ephemeral() as instance, mock.patch(
        _GUARD, return_value=None
    ), mock.patch(_BY_DATE, return_value={_TODAY: files}):
        result = sensors._sensor_result(
            dagster.build_sensor_context(instance=instance),
            universal_constants.CYCLECOUNT_CONFIG,
            mock.Mock(),
        )
    assert isinstance(result, dagster.SensorResult)
    return [str(request.run_key) for request in result.run_requests or []]


def test_a_second_file_of_a_date_gets_a_run_of_its_own() -> None:
    """Without the files in the key, the date's spent key would block it."""
    first = deliveries.Delivery("a.csv", 1, 1, pathlib.Path("/a.csv"))
    second = deliveries.Delivery("b.csv", 1, 1, pathlib.Path("/b.csv"))

    (before,) = _run_keys([first])
    (after,) = _run_keys([first, second])

    assert _TODAY.isoformat() in before
    assert before != after
