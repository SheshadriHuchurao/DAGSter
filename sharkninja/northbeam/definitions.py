"""Dagster definitions for the Northbeam orders export."""

import dagster
from sharkninja.common import env_id, utils
from sharkninja.northbeam import _constants
from sharkninja.northbeam.assets import orders

_asset_loader = utils.AssetLoader(_constants.DOMAIN)
_assets = _asset_loader.load(orders)

_orders_job = utils.define_asset_job(_constants.DOMAIN, "orders", _assets)


@dagster.schedule(
    job=_orders_job,
    name=f"{_constants.DOMAIN}_orders_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def _orders_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> dagster.RunRequest | dagster.SkipReason:
    """A run every 3 hours. The schedule skips a tick while a run sends."""
    skip_reason = utils.skip_reason_if_job_running(context, _orders_job.name)
    return skip_reason or dagster.RunRequest()


defs = dagster.Definitions(
    assets=_assets,
    jobs=[_orders_job],
    schedules=[_orders_schedule],
)
