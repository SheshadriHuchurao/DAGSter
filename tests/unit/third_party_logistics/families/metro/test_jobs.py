"""In this module are tests for the Metro jobs."""

from typing import Final
from unittest import mock

import dagster
from sharkninja.third_party_logistics import _constants, _sftp_automation
from sharkninja.third_party_logistics.families.metro import jobs

_ACCOUNT_GUARD: Final = (
    "sharkninja.third_party_logistics._sftp_automation"
    ".skip_reason_if_account_busy"
)


def test_each_report_has_its_own_job() -> None:
    """One report's failure must not fail another."""
    assert {
        job.name
        for job in (
            jobs.metro_d2c_cyclecount_migrated_job,
            jobs.metro_rtl_cyclecount_migrated_job,
            jobs.metro_inventory_migrated_job,
        )
    } == {
        "third_party_logistics_metro_d2c_cyclecount_migrated",
        "third_party_logistics_metro_rtl_cyclecount_migrated",
        "third_party_logistics_metro_inventory_migrated",
    }


def test_metros_jobs_are_registered_on_the_caftp_account() -> None:
    """The account guard then sees them, whichever family asks."""
    assert {
        "metro_d2c_cyclecount_migrated",
        "metro_rtl_cyclecount_migrated",
        "metro_inventory_migrated",
    } <= set(_sftp_automation.account_jobs(_constants.CAFTP_ACCOUNT))


def test_the_guard_is_the_accounts() -> None:
    """Metro skips while any job on the caftp account runs."""
    context = dagster.build_sensor_context()
    with mock.patch(_ACCOUNT_GUARD) as guard:
        jobs.skip_reason_if_the_account_is_busy(context)

    guard.assert_called_once_with(context, _constants.CAFTP_ACCOUNT)
