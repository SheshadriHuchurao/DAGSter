"""Dagster jobs and schedules for the Walmart Cloud Feeds tables."""

from typing import Any, Optional

import dagster
from sharkninja.common import env_id, utils

from . import _constants
from .assets import tables


def build_definitions(
    assets: list[dagster.AssetsDefinition],
    shared_tables: tuple[
        _constants.SharedTable, ...
    ] = _constants.ALL_SHARED_TABLES,
) -> dagster.Definitions:
    """Separate daily jobs for each feed, plus monthly full reloads.

    A failure in one country does not stop the other country's load.
    """
    all_jobs: list[Any] = []
    all_schedules: list[Any] = []
    for feed in _constants.FEEDS:
        feed_assets = [
            asset for asset in assets if _feed_code(asset) == feed.code
        ]
        if not feed_assets:
            continue
        job = utils.define_asset_job(
            _constants.DOMAIN, f"{feed.name_prefix}ingest", feed_assets
        )
        all_jobs.append(job)
        all_schedules.append(
            dagster.ScheduleDefinition(
                name=f"{job.name}_schedule",
                job=job,
                cron_schedule=(
                    f"{_constants.SCHEDULE_MINUTE} "
                    f"{_constants.SCHEDULE_HOUR} * * *"
                ),
                execution_timezone=_constants.SCHEDULE_TIMEZONE,
                default_status=env_id.default_schedule_status,
            )
        )
    for shared_table in shared_tables:
        reload = _full_reload(assets, shared_table)
        if reload is not None:
            all_jobs.append(reload[0])
            all_schedules.append(reload[1])
    return dagster.Definitions(
        assets=[*assets], jobs=all_jobs, schedules=all_schedules
    )


def _feed_code(asset: dagster.AssetsDefinition) -> str:
    """The code of the asset's feed. An untagged asset belongs to the US."""
    for tags in asset.tags_by_key.values():
        if _constants.FEED_TAG in tags:
            return tags[_constants.FEED_TAG]
    return _constants.US_FEED.code


def _full_reload(
    assets: list[dagster.AssetsDefinition],
    shared_table: _constants.SharedTable,
) -> Optional[tuple[Any, dagster.ScheduleDefinition]]:
    """A monthly full reload, for older values that the daily run skips."""
    if shared_table.recent_values is None:
        return None
    # Exact names, so that a table with a longer name does not match.
    names = {
        f"{shared_table.asset_prefix}_{suffix}"
        for suffix in ("files_s3", "snowflake")
    }
    table_assets = [
        asset
        for asset in assets
        if any(key.to_user_string() in names for key in asset.keys)
    ]
    if not table_assets:
        return None
    job = utils.define_asset_job(
        _constants.DOMAIN,
        f"{shared_table.job_suffix}_full_reload",
        table_assets,
    )
    return job, dagster.ScheduleDefinition(
        name=f"{job.name}_schedule",
        job=job,
        cron_schedule=(
            f"{_constants.SCHEDULE_MINUTE} {_constants.FULL_RELOAD_HOUR} "
            f"{_constants.FULL_RELOAD_DAY_OF_MONTH} * *"
        ),
        execution_timezone=_constants.SCHEDULE_TIMEZONE,
        default_status=env_id.default_schedule_status,
        run_config={
            "ops": {
                f"{shared_table.asset_prefix}_files_s3": {
                    "config": {"full_reload": True}
                }
            }
        },
    )


all_assets = utils.AssetLoader(_constants.DOMAIN).load(tables)
defs = build_definitions(all_assets)
