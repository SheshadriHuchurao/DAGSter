"""Unit tests for definitions.py in sharkninja.oracle_atp."""

# pylint: disable=redefined-outer-name, protected-access

import datetime

import pytest

import dagster
from sharkninja.oracle_atp import definitions as defs_module


def test_defs_initialization():
    """Definitions should expose the assets, jobs, schedules, and resources from the module."""
    definitions = defs_module.defs

    # Assets/jobs/schedules are exactly what the module builds
    assert definitions.assets == defs_module._oracle_atp_assets
    assert definitions.jobs == defs_module._oracle_atp_jobs
    assert definitions.schedules == defs_module._oracle_atp_schedules

    # Resource keys should include Oracle ATP + the (per-table) name injector resource
    resource_keys = set(definitions.resources.keys())
    assert "oracle_atp" in resource_keys
    assert "oracle_atp_table_name" in resource_keys


def test_job_per_table_names_and_count():
    """One job per table, with the expected naming scheme."""
    tables = list(defs_module._constants.ORACLE_TABLE_NAMES)
    jobs = defs_module._oracle_atp_jobs

    assert len(jobs) == len(tables)

    expected_names = {f"oracle_atp_load_{t.lower()}" for t in tables}
    actual_names = {j.name for j in jobs}
    assert actual_names == expected_names


def test_pick_and_asn_tables_have_jobs() -> None:
    """The tables behind the pick-error, unassigned-pick and ASN data load."""
    job_names = {j.name for j in defs_module._oracle_atp_jobs}

    assert {
        "oracle_atp_load_xxsn_ui_edi_945_hdr_tbl",
        "oracle_atp_load_xxsn_transfer_orders_ui_stg",
        "oracle_atp_load_xxsn_inv_shipment_ui_arch",
    } <= job_names


def test_schedule_cron_and_alignment_to_jobs():
    """Each schedule should point to its job, have the hourly cron, and follow the naming scheme."""
    jobs_by_name = {j.name: j for j in defs_module._oracle_atp_jobs}

    for sched in defs_module._oracle_atp_schedules:
        # Cron expression set in _schedule_for_job
        assert sched.cron_schedule == "5 * * * *"

        # Schedule must target one of our generated jobs
        assert sched.job is jobs_by_name[sched.job.name]

        # Name follows f"{job.name}_hourly"
        assert sched.name == f"{sched.job.name}_hourly"


def _evaluate_schedule(tick: datetime.datetime) -> object:
    """Evaluates the first table schedule at ``tick``."""
    schedule = defs_module._oracle_atp_schedules[0]
    with dagster.instance_for_test() as instance:
        context = dagster.build_schedule_context(
            instance=instance, scheduled_execution_time=tick
        )
        return schedule(context)


def test_schedule_requests_last_complete_hour() -> None:
    """The 10:05 tick loads the 09:01 to 10:01 partition, as before."""
    tick = datetime.datetime(2026, 11, 27, 10, 5, tzinfo=datetime.UTC)

    request = _evaluate_schedule(tick)

    assert isinstance(request, dagster.RunRequest)
    assert request.partition_key == "2026-11-27-09:01"
    assert request.run_key == "2026-11-27-09:01"


def test_schedule_skips_while_previous_run_loads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run still in progress, such as a first full load, skips the tick."""
    skip = dagster.SkipReason("A run is already in progress")
    monkeypatch.setattr(
        defs_module.utils, "skip_reason_if_job_running", lambda *_: skip
    )
    tick = datetime.datetime(2026, 11, 27, 10, 5, tzinfo=datetime.UTC)

    assert _evaluate_schedule(tick) is skip
