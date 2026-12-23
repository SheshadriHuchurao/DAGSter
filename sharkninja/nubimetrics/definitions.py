"""Dagster definitions for the Nubimetrics project.

One job over all five markets, with the assets kept region-scoped. The markets
share no edges, so Dagster's executor runs them concurrently inside the single
run; keeping them as separate assets is what preserves per-market retry and
makes a failing market identifiable in the UI.

Unpartitioned, deliberately. The schedule needs no month picked for it:
``_api.months_to_fetch`` gives the current month plus the previous one for the
first ``LOOKBACK_DAYS`` of a month. A month outside that window is reached by
configuring a range on the listings assets - see
``sites.SalesListingsConfig`` - which is a per-run choice rather than a
permanent partition set growing every month past what the vendor serves.

Idempotency never depended on partitions: ``report_month`` is a column in the
MERGE key, so a run replaces exactly the months it fetched.
"""

from typing import Any

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import sites

# Through utils.AssetLoader, per AGENTS.md, rather than calling the factory here.
# sites.ASSETS is itself derived from _constants.SITES, so nothing can be left
# out at either step: adding a market or an asset reaches the job automatically.
all_assets = utils.AssetLoader(_constants.DOMAIN).load(sites)

# One job, not one per market: the markets are independent subgraphs so the
# executor still parallelises them, and one schedule is easier to reason about.
# Trade-off: a failing market marks the whole run failed.
nubimetrics_job = utils.define_asset_job(
    _constants.DOMAIN,
    "ingest",
    all_assets,
)

# env_id.default_schedule_status is the house rule; SCHEDULES_ENABLED is the
# override for a module that has never run. See _constants for why it is open.
_schedule_status = (
    env_id.default_schedule_status
    if _constants.SCHEDULES_ENABLED
    else dagster.DefaultScheduleStatus.STOPPED
)

# Daily, because the vendor republishes the open month every afternoon: its
# figures change until the month closes, and the MERGE makes each re-pull
# replace rather than accumulate.
#
# Which months a run covers is decided inside the assets, not here - see
# _api.months_to_fetch. A plain ScheduleDefinition is therefore enough: there
# is no partition to select and nothing for the schedule to compute.
#
# No dagster/concurrency_key tag: ScheduleDefinition rejects the reserved
# prefix, and one daily run cannot overlap itself at this runtime.
nubimetrics_daily_schedule = dagster.ScheduleDefinition(
    name=f"{nubimetrics_job.name}_schedule",
    job=nubimetrics_job,
    cron_schedule=(
        f"{_constants.SCHEDULE_MINUTE} "
        f"{_constants.SCHEDULE_BASE_HOUR_UTC} * * *"
    ),
    execution_timezone=_constants.SCHEDULE_TIMEZONE,
    default_status=_schedule_status,
)


all_jobs: list[Any] = [nubimetrics_job]
all_schedules: list[Any] = [nubimetrics_daily_schedule]


defs = dagster.Definitions(
    assets=[*all_assets],
    jobs=all_jobs,
    schedules=all_schedules,
)
