"""Dagster definitions for the Bazaarvoice reviews project."""

import datetime

import dagster
from dagster._core.definitions import unresolved_asset_job_definition
from sharkninja.common import env_id, utils

from . import _constants
from .assets import reviews

all_assets = utils.AssetLoader(_constants.DOMAIN).load(reviews)


def run_request_for_tick(
    region: _constants.Region, tick: datetime.datetime
) -> dagster.RunRequest:
    """The run that one schedule tick requests for a region.

    The pulls in hours 00 and 05 load yesterday. The other pulls load today.
    """
    tick = tick.astimezone(datetime.UTC)
    days_back = 1 if tick.hour in _constants.PREVIOUS_DAY_PULL_HOURS else 0
    partition_day = tick.date() - datetime.timedelta(days=days_back)
    partition_key = partition_day.strftime(_constants.DATE_FORMAT)
    is_full = (tick.weekday(), tick.hour) == (
        _constants.FULL_REFRESH_WEEKDAY,
        _constants.FULL_REFRESH_HOUR,
    )
    mode: reviews.Mode = "full" if is_full else "check"
    return dagster.RunRequest(
        partition_key=partition_key,
        # Today's key runs four times a day, so the tick makes the key unique.
        run_key=f"{partition_key}_{tick:%Y%m%dT%H%MZ}",
        run_config=dagster.RunConfig(
            ops={region.asset_name: reviews.ReviewsConfig(mode=mode)}
        ),
        tags={
            _constants.MODE_TAG: mode,
            _constants.MAX_RUNTIME_TAG: str(
                _constants.SCHEDULED_RUN_MAX_SECONDS
            ),
        },
    )


def _assets_named(
    names: tuple[str, ...],
) -> list[dagster.AssetsDefinition]:
    """The loaded assets matching the given names.

    Selected out of the loaded collection rather than the factory's return
    value, so the jobs and ``Definitions`` reference the same objects.
    """
    wanted = set(names)
    return [
        asset for asset in all_assets if asset.key.to_user_string() in wanted
    ]


def _build_job(
    region: _constants.Region,
) -> unresolved_asset_job_definition.UnresolvedAssetJobDefinition:
    """Builds the asset job that materializes one region's asset."""
    return utils.define_asset_job(
        _constants.DOMAIN,
        f"reviews_{region.slug}",
        _assets_named((region.asset_name,)),
    )


def _build_schedule(
    region: _constants.Region,
    job: unresolved_asset_job_definition.UnresolvedAssetJobDefinition,
    index: int,
) -> dagster.ScheduleDefinition:
    """Builds the schedule of six pulls a day for one region's job."""
    stagger = index * _constants.SCHEDULE_STAGGER_MINUTES
    pull_times = _constants.REGION_PULL_TIMES.get(
        region.code, _constants.PULL_TIMES
    )

    @dagster.schedule(
        name=f"bazaarvoice_reviews_{region.slug}_schedule",
        cron_schedule=[
            f"{minute + stagger} {hour} * * *" for hour, minute in pull_times
        ],
        job=job,
        execution_timezone=_constants.TIMEZONE,
        default_status=env_id.default_schedule_status,
    )
    def _schedule(
        context: dagster.ScheduleEvaluationContext,
    ) -> dagster.RunRequest | dagster.SkipReason:
        """Requests the region's next pull, unless its last pull still runs."""
        skip_reason = utils.skip_reason_if_job_running(context, job.name)
        if skip_reason:
            return skip_reason
        tick = context.scheduled_execution_time or datetime.datetime.now(
            datetime.UTC
        )
        return run_request_for_tick(region, tick)

    return _schedule


all_jobs = [_build_job(region) for region in _constants.REGIONS]

all_schedules = [
    _build_schedule(region, job, index)
    for index, (region, job) in enumerate(zip(_constants.REGIONS, all_jobs))
]

defs = dagster.Definitions(
    assets=all_assets,
    jobs=all_jobs,
    schedules=all_schedules,
)
