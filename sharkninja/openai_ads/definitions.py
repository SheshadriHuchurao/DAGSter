"""Dagster definitions for the OpenAI Ads insights project."""

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import ad_insights

all_assets = utils.AssetLoader(_constants.DOMAIN).load(ad_insights)

# One job per account, so each market runs, fails and re-runs on its own.
ad_insights_jobs = [
    utils.define_asset_job(
        _constants.DOMAIN,
        f"ad_insights_{account.slug}",
        dagster.AssetSelection.assets(account.asset_name),
    )
    for account in _constants.AD_ACCOUNTS
]

ad_insights_schedules = [
    dagster.ScheduleDefinition(
        name=f"{job.name}_schedule",
        job=job,
        cron_schedule=_constants.SCHEDULE_CRON,
        execution_timezone=_constants.TIMEZONE,
        default_status=env_id.default_schedule_status,
    )
    for job in ad_insights_jobs
]

defs = dagster.Definitions(
    assets=all_assets,
    jobs=ad_insights_jobs,
    schedules=ad_insights_schedules,
)
