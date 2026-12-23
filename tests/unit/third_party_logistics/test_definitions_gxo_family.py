"""In this module are tests for the GXO-family sensors and schedules.

Split out of `test_definitions` rather than kept beside the other sites'
tests, because that module reached pylint's thousand-line limit. The two
GXO-family sites are the only automation in this domain whose sensors and
schedules are generated from a shared factory, so they read as one block
anyway.

Three things here are load bearing rather than routine. The glob tests:
both sites deliver into one `/Received` directory, so a listing one
character too loose would let one site's sensor request a partition for the
other site's delivery. The cross-site guard tests: both sites' jobs read
one SFTP account, and the `gxo_sftp` pool caps nothing until a limit is
configured on the deployment, so the guard in code is what serializes them.
The date tests: a run key is the delivery's date, so a schedule that read
the wall clock instead of its own tick would recover the wrong day.
"""

import datetime
from collections.abc import Iterator
from typing import Final, Union
from unittest import mock

import pytest

import dagster
from sharkninja.third_party_logistics import _constants, definitions
from sharkninja.third_party_logistics.assets import _gxo_family
from tests.unit import _utils

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_GUARD = (
    "sharkninja.third_party_logistics.definitions."
    "utils.skip_reason_if_job_running"
)


# Recent enough for the sensor's lookback, whatever day the tests run.
_YESTERDAY: Final = datetime.datetime.now(
    tz=datetime.timezone.utc
).date() - datetime.timedelta(days=1)

_REPORT_STEMS: Final = {
    "inventory": "Inventory_Availability",
    "cyclecount": "Cycle_Count",
    "adjustment": "Inventory_Adjustment_Report",
    "activity": "Inventory_Activity_Prior_Day",
}


def _site_file_names(
    prefix: str, date: str, reports: Iterator[str] | None = None
) -> list:
    """One delivery name per named report, for one site and one date."""
    wanted = list(reports) if reports is not None else list(_REPORT_STEMS)
    return [
        f"{prefix}_{_REPORT_STEMS[report]}-en_{date}T080014995Z.csv"
        for report in wanted
    ]


def _gxo_file_names(date: str, reports: Iterator[str] | None = None) -> list:
    """One GXO delivery name per named report, for one date."""
    return _site_file_names("GXO_CCC", date, reports)


def _memgxo_file_names(
    date: str, reports: Iterator[str] | None = None
) -> list:
    """One MEMGXO delivery name per named report, for one date."""
    return _site_file_names("GXO_HLM", date, reports)


def test_gxo_sensor_skips_while_the_other_sites_job_runs() -> None:
    """A site's sensor skips while the *other* site's job holds the account.

    Both sites' jobs read one SFTP account, and each site's own overlap
    guard cannot see the other's runs, so without this GXO's sensor would
    launch while MEMGXO's job held it. The `gxo_sftp` pool is the only
    other control and a pool caps nothing until a limit is configured on
    the deployment, so this is what makes the serialization hold anywhere.
    """
    resource = _utils.build_mock_sftp_resource(_gxo_file_names("2026-09-03"))
    skip = dagster.SkipReason("memgxo is already in progress")

    def only_memgxo(
        _context: object, job_name: str
    ) -> Union[dagster.SkipReason, None]:
        return skip if job_name == "third_party_logistics_memgxo" else None

    with mock.patch(_GUARD, side_effect=only_memgxo):
        result = definitions.gxo(
            dagster.build_sensor_context(), gxo_sftp_resource=resource
        )

    assert result is skip
    # The delivery is never listed, because the guard runs before it.
    resource.get_client.assert_not_called()


def test_gxo_sensor_requests_a_run_for_a_complete_batch() -> None:
    """A date with all four reports is requested once, keyed on the date.

    Keying the request on the date rather than the file's mtime is what
    stops the duplicate concurrent runs that cost the deprecated pipeline
    four red runs on 2026-08-27: mtime advances while a 3PL is still
    writing, so an mtime key minted a fresh run key on every tick.
    """
    date = _YESTERDAY.isoformat()
    resource = _utils.build_mock_sftp_resource(_gxo_file_names(date))

    with dagster.DagsterInstance.ephemeral() as instance, mock.patch(
        _GUARD, return_value=None
    ):
        result = definitions.gxo(
            dagster.build_sensor_context(instance=instance),
            gxo_sftp_resource=resource,
        )

    assert isinstance(result, dagster.SensorResult)
    requests = result.run_requests
    assert requests is not None
    assert [request.run_key for request in requests] == [
        f"loading_gxo__{date}"
    ]
    assert [request.partition_key for request in requests] == [date]


def test_gxo_sensor_requests_one_date_a_tick() -> None:
    """Tests only the oldest complete batch is requested, so one table's
    loads are throttled; the guard holds the next until it ends."""
    dates = [
        (_YESTERDAY - datetime.timedelta(days=offset)).isoformat()
        for offset in (0, 1)
    ]
    resource = _utils.build_mock_sftp_resource(
        [name for date in dates for name in _gxo_file_names(date)]
    )

    with dagster.DagsterInstance.ephemeral() as instance, mock.patch(
        _GUARD, return_value=None
    ):
        result = definitions.gxo(
            dagster.build_sensor_context(instance=instance),
            gxo_sftp_resource=resource,
        )

    assert isinstance(result, dagster.SensorResult)
    assert [
        request.partition_key for request in result.run_requests or []
    ] == [dates[1]]


@pytest.mark.parametrize(
    "bad_date",
    [
        (_YESTERDAY + datetime.timedelta(days=30)).isoformat(),
        "2026-09-31",
    ],
)
def test_gxo_sensor_skips_a_future_or_impossible_date(bad_date: str) -> None:
    """Tests a name dated beyond the partitions, or on no real day, neither
    is requested nor stops a valid batch being requested."""
    date = _YESTERDAY.isoformat()
    resource = _utils.build_mock_sftp_resource(
        _gxo_file_names(date) + _gxo_file_names(bad_date)
    )

    with dagster.DagsterInstance.ephemeral() as instance, mock.patch(
        _GUARD, return_value=None
    ):
        result = definitions.gxo(
            dagster.build_sensor_context(instance=instance),
            gxo_sftp_resource=resource,
        )

    assert isinstance(result, dagster.SensorResult)
    assert [
        request.partition_key for request in result.run_requests or []
    ] == [date]


def test_gxo_sensor_ignores_a_batch_older_than_the_lookback() -> None:
    """Tests a stale batch left in `/Received` is a backfill's, not a
    tick's, now the partitions reach back to 2024."""
    stale = _YESTERDAY - datetime.timedelta(
        days=_constants.GXO_SENSOR_LOOKBACK_DAYS + 1
    )
    resource = _utils.build_mock_sftp_resource(
        _gxo_file_names(stale.isoformat())
    )

    with mock.patch(_GUARD, return_value=None):
        result = definitions.gxo(
            dagster.build_sensor_context(), gxo_sftp_resource=resource
        )

    assert isinstance(result, dagster.SkipReason)


def test_gxo_sensor_waits_for_a_partial_batch() -> None:
    """A date missing one report is not requested at all.

    The whole batch is uploaded together, so a partial listing means an
    upload still in progress. Requesting it would spend the partition's one
    run key on a run whose missing reports must fail, losing the day until
    the backstop recovers it; waiting costs one five-minute tick.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        _gxo_file_names(
            "2026-09-03", iter(["inventory", "cyclecount", "adjustment"])
        )
    )

    with mock.patch(_GUARD, return_value=None):
        result = definitions.gxo(context, gxo_sftp_resource=resource)

    assert isinstance(result, dagster.SkipReason)


def test_gxo_sensor_reads_only_the_received_directory() -> None:
    """The sensor never lists an archive folder.

    `_gxo_family.find_delivered_file` does fall back to the archive, but the
    sensor must not: those folders hold roughly 3.4 years of deliveries, so
    a sensor reading them would request a partition for every historical
    date on its first tick.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource([])

    with mock.patch(_GUARD, return_value=None), mock.patch(
        "sharkninja.third_party_logistics.definitions.sftp"
        ".list_attr_tolerating_missing_directory",
        return_value=[],
    ) as mock_list:
        definitions.gxo(context, gxo_sftp_resource=resource)

    listed = {call.args[2] for call in mock_list.call_args_list}
    assert listed == {_gxo_family.INITIAL_SFTP_DIRECTORY}
    archives = {
        f"/{directory}"
        for directory in _constants.GXO_ARCHIVE_DIRECTORIES.values()
    }
    assert not {str(directory) for directory in listed} & archives


def test_gxo_sensor_ignores_dates_before_the_first_partition() -> None:
    """A delivery older than the partition definition is not requested.

    `/Received` has held a 2023 reject before now, and a partition key
    outside the definition cannot be requested at all.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(_gxo_file_names("2023-04-05"))

    with mock.patch(_GUARD, return_value=None):
        result = definitions.gxo(context, gxo_sftp_resource=resource)

    assert isinstance(result, dagster.SkipReason)


def test_gxo_sensor_skips_an_empty_directory() -> None:
    """No delivery yet is a skip, not a failure.

    `/Received` is empty for most of the day - the batch lands at 08:53 UTC
    and is moved out within a few hours - so this is the sensor's normal
    resting state.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource([])

    with mock.patch(_GUARD, return_value=None):
        result = definitions.gxo(context, gxo_sftp_resource=resource)

    assert isinstance(result, dagster.SkipReason)


def test_memgxo_sensor_ignores_the_gxo_sites_files() -> None:
    """One site's sensor does not fire for the other site's delivery.

    Both sites deliver into the same directory and three of the four stems
    begin `Inventory`, so this is the check that the per-report globs are
    doing their job.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(_gxo_file_names("2026-09-03"))

    with mock.patch(_GUARD, return_value=None):
        result = definitions.memgxo(context, gxo_sftp_resource=resource)

    assert isinstance(result, dagster.SkipReason)


@pytest.mark.parametrize(
    ("schedule", "site"),
    [
        (definitions.gxo_additional_schedule, "gxo"),
        (definitions.memgxo_additional_schedule, "memgxo"),
    ],
)
def test_gxo_family_schedule_uses_its_own_run_key(
    schedule: dagster.ScheduleDefinition, site: str
) -> None:
    """The backstop's run key differs from the sensor's, or it does nothing.

    A run key is spent when a run is requested, not when it succeeds, so a
    requested run that failed is one the sensor will never request again.
    This schedule recovers that partition - but only because Dagster has not
    seen this key before.
    """
    context = dagster.build_schedule_context(
        scheduled_execution_time=datetime.datetime(
            2026, 9, 3, 14, 0, tzinfo=datetime.timezone.utc
        )
    )

    resource = _utils.build_mock_sftp_resource(
        _gxo_file_names("2026-09-03") + _memgxo_file_names("2026-09-03")
    )

    with mock.patch(_GUARD, return_value=None):
        result = schedule(context, gxo_sftp_resource=resource)

    assert isinstance(result, dagster.RunRequest)
    # Read through `getattr` for the reason given on the Barrett equivalent.
    run_key = getattr(result, "run_key")
    assert run_key.startswith(f"loading_{site}__manual__")
    assert getattr(result, "partition_key") in run_key


@pytest.mark.parametrize(
    "schedule",
    [
        definitions.gxo_additional_schedule,
        definitions.memgxo_additional_schedule,
    ],
)
def test_gxo_family_schedule_recovers_the_ticks_own_date(
    schedule: dagster.ScheduleDefinition,
) -> None:
    """A late tick recovers its own date, not the date it is evaluated on.

    The backstops fire at 14:00 and 14:30 UTC, close enough to the end of
    the day that a tick Dagster evaluates late - or replays - can run after
    the UTC date has rolled over. Reading the wall clock there would recover
    the wrong day, and spend a run key on it.
    """
    tick_time = datetime.datetime(
        2026, 9, 3, 14, 0, tzinfo=datetime.timezone.utc
    )
    context = dagster.build_schedule_context(
        scheduled_execution_time=tick_time
    )
    resource = _utils.build_mock_sftp_resource(
        _gxo_file_names("2026-09-03") + _memgxo_file_names("2026-09-03")
    )

    with mock.patch(_GUARD, return_value=None):
        result = schedule(context, gxo_sftp_resource=resource)

    assert isinstance(result, dagster.RunRequest)
    assert getattr(result, "partition_key") == "2026-09-03"
    assert getattr(result, "run_key").endswith("__2026-09-03")


@pytest.mark.parametrize(
    "schedule",
    [
        definitions.gxo_additional_schedule,
        definitions.memgxo_additional_schedule,
    ],
)
def test_gxo_family_schedule_skips_while_a_run_is_in_flight(
    schedule: dagster.ScheduleDefinition,
) -> None:
    """Both backstops hold the same overlap guard the sensors hold."""
    context = dagster.build_schedule_context()
    skip = dagster.SkipReason("a run is already in progress")

    with mock.patch(_GUARD, return_value=skip) as mock_guard:
        result = schedule(context, gxo_sftp_resource=mock.Mock())

    assert result is skip
    # Both backstops now check both sites, and the first one checked is
    # enough to skip - so the job name asserted here is the first site's
    # whichever schedule is under test, not the schedule's own.
    assert mock_guard.call_args.args[1] == (
        f"third_party_logistics_{_constants.GXO_FAMILY_SITES[0]}"
    )


@pytest.mark.parametrize(
    ("schedule", "site"),
    (
        (definitions.gxo_additional_schedule, "gxo"),
        (definitions.memgxo_additional_schedule, "memgxo"),
    ),
)
def test_gxo_family_schedule_skips_for_the_other_sites_run(
    schedule: dagster.ScheduleDefinition, site: str
) -> None:
    """A backstop skips while the *other* site's job holds the account.

    The two sites' jobs read one SFTP account, so each site's own overlap
    guard is not enough: without this, GXO's backstop would launch while
    MEMGXO's job held it. The `gxo_sftp` pool cannot be relied on for this,
    because a pool caps nothing until a limit is configured on the
    deployment.
    """
    other = "memgxo" if site == "gxo" else "gxo"
    skip = dagster.SkipReason(f"{other} is already in progress")

    def only_the_other_site(
        _context: object, job_name: str
    ) -> Union[dagster.SkipReason, None]:
        return skip if job_name == f"third_party_logistics_{other}" else None

    with mock.patch(_GUARD, side_effect=only_the_other_site):
        result = schedule(
            dagster.build_schedule_context(),
            gxo_sftp_resource=mock.Mock(),
        )

    assert result is skip


def test_gxo_family_schedules_are_offset_from_each_other() -> None:
    """The two sites' backstops do not fire at the same minute.

    They read the same SFTP account, and concurrent reads on it contend -
    the account refuses a second session.
    """
    assert _constants.GXO_SCHEDULE_CRON != _constants.MEMGXO_SCHEDULE_CRON
    assert definitions.gxo_additional_schedule.cron_schedule == "0 14 * * *"
    assert (
        definitions.memgxo_additional_schedule.cron_schedule == "30 14 * * *"
    )


@pytest.mark.parametrize(
    ("schedule", "site"),
    [
        (definitions.gxo_additional_schedule, "gxo"),
        (definitions.memgxo_additional_schedule, "memgxo"),
    ],
)
def test_gxo_family_schedule_skips_when_the_site_delivered_nothing(
    schedule: dagster.ScheduleDefinition, site: str
) -> None:
    """A backstop must not request a partition with no delivery behind it.

    Requesting unconditionally is harmless for a site that delivers daily
    and a red run every single day for one that has stopped. MEMGXO is
    exactly that - its newest delivery is 2025-02-17 - so before this check
    its backstop asked for the current partition on every tick in STG and
    PROD, and every one of those runs had to fail at `find_delivered_file`.
    A job that is red every day trains everyone to ignore it.
    """
    context = dagster.build_schedule_context(
        scheduled_execution_time=datetime.datetime(
            2026, 9, 3, 14, 0, tzinfo=datetime.timezone.utc
        )
    )
    # The account lists nothing at all for either site.
    resource = _utils.build_mock_sftp_resource([])

    with mock.patch(_GUARD, return_value=None):
        result = schedule(context, gxo_sftp_resource=resource)

    assert isinstance(result, dagster.SkipReason)
    assert site in str(getattr(result, "skip_message"))


def test_memgxo_schedule_skips_on_a_gxo_only_delivery() -> None:
    """MEMGXO's backstop is not satisfied by the other site's batch.

    Both sites deliver into one directory, so the completeness check has to
    apply MEMGXO's own prefix. If it did not, GXO's daily batch would make
    MEMGXO's backstop request a partition its assets cannot find - the same
    permanently red job, arrived at from the other direction.
    """
    context = dagster.build_schedule_context(
        scheduled_execution_time=datetime.datetime(
            2026, 9, 3, 14, 30, tzinfo=datetime.timezone.utc
        )
    )
    resource = _utils.build_mock_sftp_resource(_gxo_file_names("2026-09-03"))

    with mock.patch(_GUARD, return_value=None):
        result = definitions.memgxo_additional_schedule(
            context, gxo_sftp_resource=resource
        )

    assert isinstance(result, dagster.SkipReason)


def test_gxo_family_schedule_requests_a_complete_delivery() -> None:
    """The check does not stop a real recovery from being requested."""
    context = dagster.build_schedule_context(
        scheduled_execution_time=datetime.datetime(
            2026, 9, 3, 14, 0, tzinfo=datetime.timezone.utc
        )
    )
    resource = _utils.build_mock_sftp_resource(_gxo_file_names("2026-09-03"))

    with mock.patch(_GUARD, return_value=None):
        result = definitions.gxo_additional_schedule(
            context, gxo_sftp_resource=resource
        )

    assert isinstance(result, dagster.RunRequest)
    assert getattr(result, "partition_key") == "2026-09-03"
