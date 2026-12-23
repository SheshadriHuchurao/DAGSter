"""Unit tests for the CreatorIQ definitions and constants."""

import re
from unittest import mock

import dagster
from sharkninja.common import env_id
from sharkninja.creator_iq import _constants, definitions


def test_job_runs_in_process() -> None:
    """One process keeps every step on one shared API rate limit."""
    job = definitions.creator_iq_job

    assert job.name == "creator_iq_ingest"
    assert job.executor_def is dagster.in_process_executor
    assert (job.tags or {}).get("domain") == "creator_iq"


def test_schedule_runs_every_hour() -> None:
    """The schedule runs every hour, at minute 30, after the dbt run ends."""
    schedule = definitions.creator_iq_hourly_schedule

    assert schedule.name == "creator_iq_hourly_schedule"
    assert schedule.cron_schedule == "30 * * * *"
    assert schedule.execution_timezone == "America/New_York"
    assert schedule.default_status == env_id.default_schedule_status


def test_schedule_skips_while_a_run_is_going() -> None:
    """A second run would share the API rate limit of the one key."""
    context = dagster.build_schedule_context()
    skip = dagster.SkipReason("running")

    with mock.patch.object(
        definitions.utils, "skip_reason_if_job_running", return_value=skip
    ):
        assert definitions.creator_iq_hourly_schedule(context) is skip


def test_schedule_requests_a_run_when_idle() -> None:
    """With no run in progress, the tick starts one."""
    context = dagster.build_schedule_context()

    with mock.patch.object(
        definitions.utils, "skip_reason_if_job_running", return_value=None
    ):
        request = definitions.creator_iq_hourly_schedule(context)

    assert isinstance(request, dagster.RunRequest)


def test_table_names_are_unique_and_production_safe() -> None:
    """Names become tables, so they must be unique and free of test tokens."""
    names = [table.name for table in _constants.TABLES]

    assert len(names) == len(set(names)) == 9
    for name in names:
        assert not re.search(r"test|tmp|temp|dummy|sample", name)


def test_s3_prefix_is_scoped_by_environment() -> None:
    """A dev run must never clear production's files."""
    prefix = _constants.PAYABLES.s3_prefix

    assert prefix == f"{env_id.path.as_posix()}/creator_iq/payables"
    assert "\\" not in prefix


def test_egc_has_its_own_job_and_schedule() -> None:
    """The EGC instance runs as its own job, every hour, on the hour."""
    job = definitions.creator_iq_egc_job
    schedule = definitions.creator_iq_egc_hourly_schedule

    assert job.name == "creator_iq_egc_ingest"
    assert job.executor_def is dagster.in_process_executor
    assert (job.tags or {}).get("domain") == "creator_iq_egc"
    assert schedule.name == "creator_iq_egc_hourly_schedule"
    assert schedule.job_name == job.name
    assert schedule.cron_schedule == "0 * * * *"
    assert schedule.default_status == env_id.default_schedule_status


def test_egc_schedule_checks_its_own_job() -> None:
    """A main run must not make the EGC tick skip, as the keys differ."""
    context = dagster.build_schedule_context()

    with mock.patch.object(
        definitions.utils, "skip_reason_if_job_running", return_value=None
    ) as skip:
        definitions.creator_iq_egc_hourly_schedule(context)

    assert skip.call_args.args[1] == "creator_iq_egc_ingest"


def test_main_instance_names_are_unchanged() -> None:
    """Renaming a main object would move production data and history."""
    table = _constants.PAYABLES

    assert table.table == "CREATOR_IQ.PAYABLES"
    assert table.stage == "CREATOR_IQ.PAYABLES_STAGE"
    assert table.asset_names == (
        "creator_iq_payables_in_s3",
        "creator_iq_load_payables_to_snowflake",
    )


def test_egc_reads_no_payments_or_lookups() -> None:
    """EGC has no payments, divisions or advertisers, so EGC skips them."""
    names = [table.name for table in _constants.EGC_TABLES]

    assert names == [
        "campaigns",
        "campaign_publishers",
        "campaign_publisher_profiles",
        "campaign_activity",
        "transactions",
    ]


def test_egc_tables_mirror_the_main_tables() -> None:
    """EGC tables match the main ones, in their own schema and S3 prefix."""
    main_tables = {table.name: table for table in _constants.TABLES}
    for egc in _constants.EGC_TABLES:
        main = main_tables[egc.name]
        assert (egc.name, egc.path, egc.keys) == (
            main.name,
            main.path,
            main.keys,
        )
        assert egc.table == f"CREATOR_IQ_EGC.{main.name.upper()}"
        assert egc.s3_prefix == (
            f"{env_id.path.as_posix()}/creator_iq_egc/{main.name}"
        )


def test_contact_fields_cover_email_phone_and_address() -> None:
    """Creator email, phone and address fields never reach S3 or Snowflake."""
    for field in (
        "Email",
        "Email1",
        "PhoneNumber1",
        "StreetAddress",
        "ZipCode",
    ):
        assert field in _constants.CONTACT_FIELDS
