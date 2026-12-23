"""In this module are tests for the families sharing the caftp account."""

from collections.abc import Callable
from typing import Final, Union
from unittest import mock

import pytest

import dagster
from sharkninja.third_party_logistics import _constants, _sftp_automation
from sharkninja.third_party_logistics.families.metro import jobs as metro_jobs
from sharkninja.third_party_logistics.families.motivational import (
    jobs as motivational_jobs,
)
from sharkninja.third_party_logistics.families.universal import (
    jobs as universal_jobs,
)

_RUNNING: Final = (
    "sharkninja.third_party_logistics._sftp_automation.utils"
    ".skip_reason_if_job_running"
)
_JOBS: Final = (
    "motivational_cyclecount_migrated",
    "motivational_inventory_migrated",
    "metro_d2c_cyclecount_migrated",
    "metro_rtl_cyclecount_migrated",
    "metro_inventory_migrated",
    "universal_inventory_migrated",
    "universal_cyclecount_migrated",
)


def test_every_job_on_the_account_is_registered() -> None:
    """Each family registers its own, so neither imports the other."""
    assert set(_JOBS) <= set(
        _sftp_automation.account_jobs(_constants.CAFTP_ACCOUNT)
    )


@pytest.mark.parametrize(
    "guard",
    [
        motivational_jobs.skip_reason_if_either_report_runs,
        metro_jobs.skip_reason_if_the_account_is_busy,
        universal_jobs.skip_reason_if_either_report_runs,
    ],
)
@pytest.mark.parametrize("running", _JOBS)
def test_each_family_defers_to_the_others_jobs(
    guard: Callable[
        [dagster.SensorEvaluationContext], Union[dagster.SkipReason, None]
    ],
    running: str,
) -> None:
    """A Metro run holds Motivational back, and the other way round."""
    skip = dagster.SkipReason(skip_message=f"{running} is running")

    def job_running(
        _context: dagster.SensorEvaluationContext, job_name: str
    ) -> Union[dagster.SkipReason, None]:
        return skip if job_name.endswith(running) else None

    with mock.patch(_RUNNING, side_effect=job_running):
        assert guard(dagster.build_sensor_context()) == skip
