"""Dagster definitions for the Meltwater project."""

from typing import Iterator

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import analytics, engagement, searches, top_analytics
from .partitions import daily_partitions_def

_asset_loader = utils.AssetLoader(_constants.DOMAIN)

all_assets = [
    *_asset_loader.load(searches),
    *_asset_loader.load(analytics),
    *_asset_loader.load(engagement),
    *_asset_loader.load(top_analytics),
]

meltwater_job = utils.define_asset_job(
    _constants.DOMAIN,
    "ingest",
    all_assets,
)


@dagster.schedule(
    name="meltwater_daily_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    job=meltwater_job,
    execution_timezone=_constants.PARTITION_TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def meltwater_daily_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> Iterator[dagster.RunRequest | dagster.SkipReason]:
    """Daily Meltwater pull for the newest available partition."""
    partition_keys = daily_partitions_def.get_partition_keys(
        current_time=context.scheduled_execution_time
    )
    if not partition_keys:
        yield dagster.SkipReason("No Meltwater partitions are available yet.")
        return

    stamp = context.scheduled_execution_time.date().isoformat()
    partition_key = partition_keys[-1]
    context.log.info(f"Requesting Meltwater partition: {partition_key}")
    yield dagster.RunRequest(
        partition_key=partition_key,
        run_key=f"{stamp}_{partition_key}",
    )


defs = dagster.Definitions(
    assets=[*all_assets],
    jobs=[meltwater_job],
    schedules=[meltwater_daily_schedule],
)
