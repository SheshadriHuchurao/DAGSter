"""In this module are tests for the UNIS `_migrated` sensors and schedules.

Split out of `test_definitions` rather than added to it, because that module
is already close to pylint's thousand-line limit.

The load bearing group here is the backstop tests. GXO's equivalent schedule
requests today's partition unconditionally, which is harmless for a live
site and a red run every single day for one that has stopped delivering.
UNIS cycle count is exactly that risk - irregular, last delivery
2026-09-01 - so these assert that a backstop skips when there is nothing to
recover, and that it recovers the tick's own date rather than the wall
clock's.
"""

import datetime
from typing import Final, Union
from unittest import mock

import pytest

import dagster
from sharkninja.third_party_logistics import (
    _constants,
    _sftp_automation,
    _unis_migrated_automation,
)
from tests.unit import _utils

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_GUARD: Final = (
    "sharkninja.third_party_logistics._unis_migrated_automation."
    "utils.skip_reason_if_job_running"
)
_EXISTS: Final = (
    "sharkninja.third_party_logistics._unis_migrated_automation."
    "_unis_family.delivery_exists"
)
_UNLOADED: Final = (
    "sharkninja.third_party_logistics._unis_migrated_automation."
    "_unloaded_partition_keys"
)
_TICK: Final = datetime.datetime(
    2026, 9, 1, 15, 0, tzinfo=datetime.timezone.utc
)

_SCHEDULES: Final = (
    (
        _unis_migrated_automation.unis_cyclecount_migrated_additional_schedule,
        "unis_cyclecount_migrated",
    ),
    (
        _unis_migrated_automation.unis_inventory_migrated_additional_schedule,
        "unis_inventory_migrated",
    ),
)


def _run(
    schedule: dagster.ScheduleDefinition,
    *,
    exists: bool = True,
    skip: Union[dagster.SkipReason, None] = None,
    tick: datetime.datetime = _TICK,
    unloaded: Union[tuple[str, ...], None] = None,
) -> Union[dagster.RunRequest, dagster.SkipReason]:
    """The schedule's result, with the SFTP lookup and the guard stubbed.

    Args:
        schedule: The backstop under test.
        exists: What `delivery_exists` returns.
        skip: What the overlap guard returns.
        tick: The scheduled execution time.
        unloaded: The partitions with no rows yet. Defaults to the tick's
          own date, the case the sensor missed today's delivery.

    Returns:
        The schedule's run request or skip.
    """
    context = dagster.build_schedule_context(scheduled_execution_time=tick)
    if unloaded is None:
        unloaded = (tick.date().isoformat(),)
    with mock.patch(_GUARD, return_value=skip), mock.patch(
        _EXISTS, return_value=exists
    ), mock.patch(_UNLOADED, return_value=sorted(unloaded)):
        result = schedule(context, unis_sftp_resource=mock.Mock())
    # `ScheduleDefinition.__call__` is typed for every shape a schedule may
    # return; these two return one of two, so narrow it here rather than in
    # every test.
    assert isinstance(result, (dagster.RunRequest, dagster.SkipReason))
    return result


@pytest.mark.parametrize(("schedule", "identifier"), _SCHEDULES)
def test_backstop_requests_the_partition_when_a_delivery_exists(
    schedule: dagster.ScheduleDefinition, identifier: str
) -> None:
    """The run key differs from the sensor's, or the backstop does nothing.

    A run key is spent when a run is requested, not when it succeeds, so a
    requested run that failed is one the sensor will never request again.
    This schedule recovers that partition - but only because Dagster has
    not seen this key before.
    """
    result = _run(schedule)

    assert isinstance(result, dagster.RunRequest)
    assert result.run_key == f"loading_{identifier}__manual__2026-09-01"
    assert result.partition_key == "2026-09-01"


@pytest.mark.parametrize(("schedule", "identifier"), _SCHEDULES)
def test_backstop_skips_when_no_delivery_can_be_found(
    schedule: dagster.ScheduleDefinition, identifier: str
) -> None:
    """Nothing to recover means a skip, not a run that must fail.

    This is the difference from the GXO family's backstop. Requesting a
    partition whose delivery is in neither the inbox nor the archive gives
    a run whose first asset raises, every day, for as long as the report
    stays quiet - and cycle count has been quiet since 2026-09-01.
    """
    result = _run(schedule, exists=False)

    assert isinstance(result, dagster.SkipReason)
    assert result.skip_message is not None
    assert identifier in result.skip_message


@pytest.mark.parametrize("schedule", [schedule for schedule, _ in _SCHEDULES])
def test_backstop_recovers_the_ticks_own_date(
    schedule: dagster.ScheduleDefinition,
) -> None:
    """A late tick recovers its own date, not the date it is evaluated on.

    These fire at 15:00 and 15:30 UTC, close enough to the end of the day
    that a tick Dagster evaluates late - or replays - can run after the UTC
    date has rolled over. Reading the wall clock there would recover the
    wrong day and spend a run key on it.
    """
    stale = datetime.datetime(2026, 8, 30, 15, 0, tzinfo=datetime.timezone.utc)
    result = _run(schedule, tick=stale)

    assert isinstance(result, dagster.RunRequest)
    assert result.partition_key == "2026-08-30"


@pytest.mark.parametrize("schedule", [schedule for schedule, _ in _SCHEDULES])
def test_backstop_recovers_an_older_partition_the_sensor_gave_up_on(
    schedule: dagster.ScheduleDefinition,
) -> None:
    """A run key is spent on request, so a failed run strands its partition.

    The sensor looks back seven days, so the partition it failed to load
    can be any date in that window rather than only today.
    """
    result = _run(schedule, unloaded=("2026-08-27",))

    assert isinstance(result, dagster.RunRequest)
    assert result.partition_key == "2026-08-27"


@pytest.mark.parametrize("schedule", [schedule for schedule, _ in _SCHEDULES])
def test_backstop_takes_the_oldest_unloaded_partition_first(
    schedule: dagster.ScheduleDefinition,
) -> None:
    """The longest stuck partition is the one most likely to be forgotten.

    Today's delivery is the sensor's job and it runs every five minutes, so
    the backstop firing mid-afternoon should spend its request on the gap
    nobody else is going to close.
    """
    result = _run(
        schedule, unloaded=("2026-08-29", "2026-08-27", "2026-09-01")
    )

    assert isinstance(result, dagster.RunRequest)
    assert result.partition_key == "2026-08-27"


@pytest.mark.parametrize("schedule", [schedule for schedule, _ in _SCHEDULES])
def test_backstop_skips_when_every_partition_has_loaded(
    schedule: dagster.ScheduleDefinition,
) -> None:
    """Nothing to recover is the normal case, and must not be a run."""
    result = _run(schedule, unloaded=())

    assert isinstance(result, dagster.SkipReason)


@pytest.mark.parametrize("schedule", [schedule for schedule, _ in _SCHEDULES])
def test_backstop_skips_while_a_run_is_in_flight(
    schedule: dagster.ScheduleDefinition,
) -> None:
    """Both backstops hold the overlap guard the sensors hold."""
    skip = dagster.SkipReason("a run is already in progress")

    result = _run(schedule, skip=skip)

    assert result is skip


def test_the_two_backstops_are_offset_from_each_other() -> None:
    """The two reports' backstops do not fire at the same minute.

    They read the same SFTP account, and concurrent reads on it contend
    with each other and with the two pipelines this replaces.
    """
    assert (
        _constants.UNIS_CYCLECOUNT_SCHEDULE_CRON
        != _constants.UNIS_INVENTORY_SCHEDULE_CRON
    )
    crons = {schedule.cron_schedule for schedule, _ in _SCHEDULES}
    assert len(crons) == 2


def test_the_backstops_do_not_share_a_slot_with_the_older_schedules() -> None:
    """13:00 and 13:30 are taken by the older UNIS, Universal and Barrett
    schedules, so four partners' loads do not write into the one schema at
    the same moment.
    """
    for schedule, _ in _SCHEDULES:
        assert schedule.cron_schedule not in ("0 13 * * *", "30 13 * * *")


@pytest.mark.parametrize(("schedule", "identifier"), _SCHEDULES)
def test_each_backstop_targets_its_own_report_only(
    schedule: dagster.ScheduleDefinition, identifier: str
) -> None:
    """A backstop runs one report's job, so one quiet report cannot fail the
    other. Inventory arrives daily while cycle count is irregular, so a job
    needing both would be red most days.
    """
    assert schedule.job_name == f"third_party_logistics_{identifier}"


def _partition_keys(
    identifier: str, file_names: list[str], *, ages: int = 3600
) -> list[str]:
    """`_unis_migrated_partition_keys` for a directory holding these names.

    The mock answers every directory with the same listing, which is
    harmless here: the real function unions the inbox and the archive, and
    a delivery appearing in both is one date either way.
    """
    resource = _utils.build_mock_sftp_resource(
        file_names,
        modified_times=[
            int(datetime.datetime.now().timestamp()) - ages for _ in file_names
        ],
    )
    context = dagster.build_sensor_context()
    return _unis_migrated_automation._unis_migrated_partition_keys(
        context, resource, _constants.unis_config(identifier)
    )


def _utc_today() -> datetime.date:
    """Today as the sensor computes it.

    `_unis_migrated_partition_keys` derives its window from
    `datetime.datetime.now(tz=datetime.timezone.utc).date()`. A local
    `date.today()` is a day ahead of that for any timezone east of
    Greenwich once it is past midnight locally, which moved every boundary
    below by a day and failed
    `test_the_sensor_ignores_a_delivery_older_than_the_lookback` at 00:03
    IST - the stale date landed exactly on the sensor's cutoff. CI runs in
    UTC, so it stayed green. Tests share the sensor's clock.
    """
    return datetime.datetime.now(tz=datetime.timezone.utc).date()


def test_the_sensor_sees_a_delivery_that_has_been_archived() -> None:
    """A delivery only in the archive is still requested.

    This is the difference from the GXO family's sensor, and it is not
    optional. `unis_inventory` and `unis_assets` move a delivery out of the
    inbox within minutes and both still run, so a sensor watching only the
    inbox never sees a current one - measured on 2026-09-08, that day's
    inventory file was already archived and the inbox held nothing newer
    than 2026-07-06.
    """
    today = _utc_today().isoformat()
    keys = _partition_keys(
        "unis_inventory_migrated",
        [f"shark_ninja_daily_inventory_report_{today}_.xlsx"],
    )

    assert keys == [today]


def test_the_sensor_ignores_a_delivery_older_than_the_lookback() -> None:
    """A date outside the window is not requested.

    The bound is what makes reading the archive safe: it holds 943 cycle
    count files back to 2021-06-28, and without a cutoff every tick would
    request a partition for each of them.
    """
    stale = (
        _utc_today()
        - datetime.timedelta(days=_constants.UNIS_SENSOR_LOOKBACK_DAYS + 1)
    ).isoformat()
    keys = _partition_keys(
        "unis_inventory_migrated",
        [f"shark_ninja_daily_inventory_report_{stale}_.xlsx"],
    )

    assert keys == []


def test_the_sensor_ignores_a_name_carrying_an_impossible_date() -> None:
    """A name's digits are read without being checked as a date.

    Dagster rejects a run request for a partition that does not exist and
    discards the whole sensor result with it, so one such name left in the
    directory would stop every valid delivery from loading on every tick.
    """
    keys = _partition_keys(
        "unis_inventory_migrated",
        ["shark_ninja_daily_inventory_report_2026-09-31_.xlsx"],
    )

    assert keys == []


def test_the_sensor_ignores_a_delivery_dated_in_the_future() -> None:
    """Partitions stop at today, so a mistyped year has none to request."""
    future = (_utc_today() + datetime.timedelta(days=365)).isoformat()
    keys = _partition_keys(
        "unis_inventory_migrated",
        [f"shark_ninja_daily_inventory_report_{future}_.xlsx"],
    )

    assert keys == []


def test_one_bad_name_does_not_cost_the_valid_deliveries() -> None:
    """The failure this guards against is collateral, not the bad name.

    A rejected request discards the whole result, so a single unusable name
    sitting in a directory nobody prunes would hold back every report that
    did arrive.
    """
    today = _utc_today().isoformat()
    keys = _partition_keys(
        "unis_inventory_migrated",
        [
            "shark_ninja_daily_inventory_report_2026-09-31_.xlsx",
            f"shark_ninja_daily_inventory_report_{today}_.xlsx",
        ],
    )

    assert keys == [today]


def test_the_sensor_ignores_a_delivery_before_the_first_partition() -> None:
    """A date before the partition start cannot be requested.

    The archive holds deliveries from 2021, and asking Dagster for a
    partition that does not exist is an error rather than a skip.
    """
    keys = _partition_keys(
        "unis_cyclecount_migrated", ["comparisonReport_2021_06_28.xlsx"]
    )

    assert keys == []


def test_the_sensor_ignores_a_file_that_has_only_just_landed() -> None:
    """A workbook still being written is not requested.

    `UNIS_MINIMUM_AGE` keeps a young file out of the listing, so a
    partition is never requested for a delivery that is still uploading.
    """
    today = _utc_today().isoformat()
    keys = _partition_keys(
        "unis_inventory_migrated",
        [f"shark_ninja_daily_inventory_report_{today}_.xlsx"],
        ages=5,
    )

    assert keys == []


def test_the_sensor_run_key_is_the_delivery_date() -> None:
    """However many ticks see a delivery, Dagster launches one run for it.

    Keying on the date rather than the file's mtime is what avoids the
    failure that cost the GXO family four red runs on 2026-08-27: mtime
    advances while a 3PL is still writing, so an mtime key minted a fresh
    key on every tick.
    """
    today = _utc_today().isoformat()
    resource = _utils.build_mock_sftp_resource(
        [f"shark_ninja_daily_inventory_report_{today}_.xlsx"],
        modified_times=[int(datetime.datetime.now().timestamp()) - 3600],
    )
    with dagster.DagsterInstance.ephemeral() as instance, mock.patch(
        _GUARD, return_value=None
    ):
        result = _unis_migrated_automation.unis_inventory_migrated(
            dagster.build_sensor_context(instance=instance),
            unis_sftp_resource=resource,
        )

    assert isinstance(result, dagster.SensorResult)
    assert result.run_requests is not None
    assert [r.run_key for r in result.run_requests] == [
        f"loading_unis_inventory_migrated__{today}"
    ]


def test_the_sensor_requests_the_oldest_unrequested_date_alone() -> None:
    """Tests a tick requests one date, skipping one whose run exists, so
    one table's loads are throttled to one a tick."""
    dates = [
        (_utc_today() - datetime.timedelta(days=offset)).isoformat()
        for offset in (1, 2, 3)
    ]
    resource = _utils.build_mock_sftp_resource(
        [f"shark_ninja_daily_inventory_report_{date}_.xlsx" for date in dates],
        modified_times=[int(datetime.datetime.now().timestamp()) - 3600] * 3,
    )
    with dagster.DagsterInstance.ephemeral() as instance, mock.patch(
        _GUARD, return_value=None
    ):
        instance.add_run(
            dagster.DagsterRun(
                job_name="third_party_logistics_unis_inventory_migrated",
                run_id="requested",
                tags={
                    _sftp_automation.RUN_KEY_TAG: (
                        f"loading_unis_inventory_migrated__{dates[2]}"
                    )
                },
            )
        )
        result = _unis_migrated_automation.unis_inventory_migrated(
            dagster.build_sensor_context(instance=instance),
            unis_sftp_resource=resource,
        )

    assert isinstance(result, dagster.SensorResult)
    assert [r.partition_key for r in result.run_requests or []] == [dates[1]]


def test_unis_sensor_skips_while_the_other_reports_job_runs() -> None:
    """A report's sensor skips while the *other* report's job holds the
    account.

    Both reports' jobs read the one UNIS account and each report's own
    overlap guard cannot see the other's runs, so without the family-wide
    guard inventory's sensor would launch while cycle count's job held it.
    This is the account that refused a second session during the 2026-08-27
    incident, and the `unis_sftp` pool caps nothing until a limit is
    configured on the deployment.
    """
    other = "third_party_logistics_unis_cyclecount_migrated"
    skip = dagster.SkipReason("cycle count is already in progress")

    def only_the_other_report(
        _context: object, job_name: str
    ) -> Union[dagster.SkipReason, None]:
        return skip if job_name == other else None

    resource = _utils.build_mock_sftp_resource(
        [
            f"shark_ninja_daily_inventory_report_{_utc_today().isoformat()}_.xlsx"
        ]
    )

    with mock.patch(_GUARD, side_effect=only_the_other_report):
        result = _unis_migrated_automation.unis_inventory_migrated(
            dagster.build_sensor_context(), unis_sftp_resource=resource
        )

    assert result is skip
    # The guard runs before the listing, so the account is never touched.
    resource.get_client.assert_not_called()


def test_unis_backstop_skips_for_the_other_reports_run() -> None:
    """Both backstops hold the same family-wide guard the sensors hold."""
    other = "third_party_logistics_unis_inventory_migrated"
    skip = dagster.SkipReason("inventory is already in progress")

    def only_the_other_report(
        _context: object, job_name: str
    ) -> Union[dagster.SkipReason, None]:
        return skip if job_name == other else None

    context = dagster.build_schedule_context(
        scheduled_execution_time=datetime.datetime(
            2026, 9, 1, 15, 0, tzinfo=datetime.timezone.utc
        )
    )

    with mock.patch(_GUARD, side_effect=only_the_other_report):
        result = _unis_migrated_automation.unis_cyclecount_migrated_additional_schedule(
            context, unis_sftp_resource=mock.Mock()
        )

    assert result is skip


def test_the_sensor_window_is_exactly_the_lookback_plus_today() -> None:
    """The tick's window is `[today - lookback, today]`, both ends included.

    Pinned because the constant's value and the number of partitions a tick
    considers are one apart and easy to conflate - a review read
    `UNIS_SENSOR_LOOKBACK_DAYS = 7` as seven partitions when the inclusive
    window gives eight. Whichever way a later change goes, the two numbers
    have to stay in step with the comment on the constant.

    The width itself is not load bearing: a date's run key is
    `loading_<identifier>__<date>`, spent once its run has been requested,
    so an extra day in the window costs one extra run once rather than one
    per tick.
    """
    lookback = _constants.UNIS_SENSOR_LOOKBACK_DAYS
    today = _utc_today()
    window_start = today - datetime.timedelta(days=lookback)
    # The premise: `earliest` is the later of the window start and the first
    # partition, so this only measures the window while the window start is
    # the later of the two. Asserted so that a clamped run fails here,
    # naming the reason, rather than in the count below.
    assert (
        window_start.isoformat()
        > _constants.unis_config(
            "unis_inventory_migrated"
        ).file_dates.first_partition
    )
    # A delivery for every day well past the window, so only the cutoff
    # decides what comes back.
    names = [
        "shark_ninja_daily_inventory_report_"
        f"{(today - datetime.timedelta(days=day)).isoformat()}_.xlsx"
        for day in range(lookback + 10)
    ]

    keys = _partition_keys("unis_inventory_migrated", names)

    assert len(keys) == lookback + 1
    assert keys[0] == window_start.isoformat()
    assert keys[-1] == today.isoformat()
