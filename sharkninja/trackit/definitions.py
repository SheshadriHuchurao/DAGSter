"""Dagster definitions for the TrackIT active-shipments pipeline."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import shipments

_asset_loader = utils.AssetLoader(_constants.DOMAIN)
_assets = _asset_loader.load(shipments)

_trackit_job = utils.define_asset_job(
    _constants.DOMAIN,
    "active_shipments",
    _assets,
)


@dagster.schedule(
    job=_trackit_job,
    name=f"{_constants.DOMAIN}_active_shipments_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def _trackit_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> dagster.RunRequest | dagster.SkipReason:
    """Daily trigger for the TrackIT active-shipments load that skips a tick
    while a prior run is still in progress.

    The load truncates and overwrites the whole table, so two concurrent runs
    could race on the TRUNCATE/COPY/UPDATE and leave the table half-loaded.
    Skipping overlapping ticks keeps runs serialized.
    """
    skip_reason = utils.skip_reason_if_job_running(context, _trackit_job.name)
    return skip_reason or dagster.RunRequest()


defs = dagster.Definitions(
    assets=_assets,
    jobs=[_trackit_job],
    schedules=[_trackit_schedule],
)
