"""In this module are tests for the module `definitions`."""

import datetime

import dagster
from dagster._core.definitions import unresolved_asset_job_definition
from sharkninja.zoom import _constants, definitions

# It is fine for tests to access protected members.
# pylint: disable=protected-access

# `dagster` does not re-export this at run time, only for type checking,
# so it must be imported from its defining module — the same path
# `definitions._define_asset_job` annotates its return type with.
_AssetJob = unresolved_asset_job_definition.UnresolvedAssetJobDefinition


def test_engagement_train_farther_back_schedule() -> None:
    """Tests the function `_engagement_train_farther_back_schedule`."""
    context = dagster.build_schedule_context(
        scheduled_execution_time=datetime.datetime(
            2025, 2, 26, 3, 30, tzinfo=datetime.UTC
        )
    )
    run_request = definitions._engagement_train_farther_back_schedule(context)
    assert isinstance(run_request, dagster.RunRequest)
    assert run_request.partition_key == "2025-02-23"


_CONFIG_DATA_SETS: dict[str, str] = {
    "queue": "queues",
    "flow": "flows",
    "disposition": "dispositions",
    "system_status": "system_statuses",
    "business_hour": "business_hours",
}
_AUTHORIZED_CONFIG_SCHEDULES: dict[str, str] = {
    f"zoom_{module_name}": _constants.CONFIG_SCHEDULE_CRON
    for module_name in _CONFIG_DATA_SETS
}


def _jobs_by_name() -> dict[str, _AssetJob | dagster.JobDefinition]:
    """Returns every Zoom job, keyed by name."""
    return {job.name: job for job in (definitions.defs.jobs or ())}


def _schedules_by_name() -> dict[str, dagster.ScheduleDefinition]:
    """Returns every Zoom `ScheduleDefinition`, keyed by name.

    The partitioned schedules are not of this type, so use
    `_cron_schedules_by_name` for anything that must cover them too.
    """
    return {
        schedule.name: schedule
        for schedule in (definitions.defs.schedules or ())
        if isinstance(schedule, dagster.ScheduleDefinition)
    }


def _cron_schedules_by_name() -> dict[str, str]:
    """Returns every Zoom schedule's cron expression, keyed by name.

    `dagster.build_schedule_from_partitioned_job` returns an
    `UnresolvedPartitionedAssetScheduleDefinition`, which holds its time
    of day in fields and has no `cron_schedule` attribute at all. Those
    are 15 of this module's 21 schedules, so a comparison that reaches
    only `ScheduleDefinition` misses most of them. An unset field means
    Dagster's default of zero.
    """
    cron_schedules = {}
    for schedule in definitions.defs.schedules or ():
        if isinstance(schedule, dagster.ScheduleDefinition):
            cron_schedule = schedule.cron_schedule
        else:
            minute = schedule.minute_of_hour or 0
            hour = schedule.hour_of_day or 0
            day_of_month = schedule.day_of_month or "*"
            day_of_week = schedule.day_of_week or "*"
            cron_schedule = f"{minute} {hour} {day_of_month} * {day_of_week}"
        assert isinstance(cron_schedule, str), schedule.name
        cron_schedules[schedule.name] = cron_schedule
    return cron_schedules


def _assets() -> list[dagster.AssetsDefinition]:
    """Returns every Zoom asset definition."""
    return [
        asset
        for asset in (definitions.defs.assets or ())
        if isinstance(asset, dagster.AssetsDefinition)
    ]


def test_every_config_data_set_has_its_own_job() -> None:
    """Tests that each configuration data set gets an independent job.

    No data flows between these endpoints, so unlike the `*_train`
    bundles they are not combined into one job.
    """
    job_names = set(_jobs_by_name())
    for module_name in _CONFIG_DATA_SETS:
        assert f"zoom_{module_name}" in job_names


def test_config_jobs_select_only_their_own_assets() -> None:
    """Tests that each configuration job selects its own four assets."""
    jobs = _jobs_by_name()
    assets = _assets()
    for module_name, data_set_name in _CONFIG_DATA_SETS.items():
        job = jobs[f"zoom_{module_name}"]
        assert isinstance(job, _AssetJob)
        assert job.selection is not None
        selected = {
            key.to_user_string() for key in job.selection.resolve(assets)
        }
        assert selected == {
            f"{data_set_name}_json",
            f"{data_set_name}_csv",
            f"{data_set_name}_s3",
            f"{data_set_name}_table",
        }


def test_config_jobs_carry_the_retry_policy() -> None:
    """Tests that every configuration job retries.

    These are unpartitioned snapshots, so a failed run cannot be
    backfilled: without a retry a transient Zoom error costs a day.
    """
    jobs = _jobs_by_name()
    for module_name in _CONFIG_DATA_SETS:
        job = jobs[f"zoom_{module_name}"]
        assert isinstance(job, _AssetJob)
        assert job.op_retry_policy == _constants.DEFAULT_RETRY_POLICY


def test_authorized_config_data_sets_are_scheduled() -> None:
    """Tests that each configuration job gets its own cron.

    The crons live in `_constants`, so this checks the wiring rather than
    the values: it fails if two jobs are given the same constant or if
    two constants are swapped between jobs.
    """
    schedules = _schedules_by_name()
    for job_name, cron_schedule in _AUTHORIZED_CONFIG_SCHEDULES.items():
        assert schedules[job_name].cron_schedule == cron_schedule


def test_config_schedules_run_after_the_user_train() -> None:
    """Tests that the configuration schedules follow `user_train`.

    `queues` and `user_queues` must land the same date for a consumer
    joining them, so the configuration jobs run after `user_train` rather
    than before it or on the following day.
    """
    cron_schedules = _cron_schedules_by_name()
    user_train_minute, user_train_hour = (
        int(field) for field in cron_schedules["zoom_user_train"].split()[:2]
    )
    for job_name in _AUTHORIZED_CONFIG_SCHEDULES:
        minute, hour = (
            int(field) for field in cron_schedules[job_name].split()[:2]
        )
        assert (hour, minute) > (user_train_hour, user_train_minute)
        assert hour == user_train_hour


def test_every_config_data_set_is_scheduled() -> None:
    """Tests that every configuration data set has a schedule.

    Each of these endpoints is authorized and verified, so a job without
    a cron would be a data set that silently never runs.
    """
    scheduled_job_names = {
        schedule.job.name
        for schedule in _schedules_by_name().values()
        if schedule.job is not None
    }
    for module_name in _CONFIG_DATA_SETS:
        job_name = f"zoom_{module_name}"
        assert job_name in set(_jobs_by_name())
        assert job_name in scheduled_job_names


def test_every_zoom_schedule_is_compared() -> None:
    """Tests that `_cron_schedules_by_name` covers every schedule.

    Without this, a schedule type the helper cannot read would silently
    shrink what `test_zoom_schedules_do_not_collide` compares.
    """
    schedules = list(definitions.defs.schedules or ())
    assert len(_cron_schedules_by_name()) == len(schedules)


def test_zoom_schedules_do_not_collide() -> None:
    """Tests that no two Zoom schedules share a cron expression.

    Two jobs firing in the same minute hit the Zoom API together and
    risk its rate limit. This covers the partitioned schedules too, so
    that a configuration cron colliding with, say, `zoom_variable_log`
    at 04:10 fails here.

    The configuration jobs are exempt from each other: they deliberately
    share one cron, because each collects serially and five together
    stay well inside Zoom's per-second limit. They are not exempt from
    colliding with anything else.
    """
    cron_schedules = {
        name: cron_schedule
        for name, cron_schedule in _cron_schedules_by_name().items()
        if name not in _AUTHORIZED_CONFIG_SCHEDULES
    }
    cron_schedules[next(iter(_AUTHORIZED_CONFIG_SCHEDULES))] = (
        _constants.CONFIG_SCHEDULE_CRON
    )
    collisions = {
        cron_schedule: sorted(
            name
            for name, other in cron_schedules.items()
            if other == cron_schedule
        )
        for cron_schedule in set(cron_schedules.values())
        if list(cron_schedules.values()).count(cron_schedule) > 1
    }
    assert not collisions
