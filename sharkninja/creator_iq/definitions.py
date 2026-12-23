"""Dagster definitions for the CreatorIQ ingestion pipeline.

Each CreatorIQ instance has its own job and hourly schedule.
"""

import dagster
from dagster._core.definitions import unresolved_asset_job_definition
from sharkninja.common import division, env_id, utils

from . import _constants
from .assets import ingest, ingest_egc


def _build_job(
    domain: division.DomainName, assets: list[dagster.AssetsDefinition]
) -> unresolved_asset_job_definition.UnresolvedAssetJobDefinition:
    """Builds the ingest job of one instance."""
    # In-process, so steps run one at a time and share one API rate limiter.
    return utils.define_asset_job(
        domain, "ingest", assets, executor_def=dagster.in_process_executor
    )


def _build_schedule(
    instance: _constants.Instance,
    job: unresolved_asset_job_definition.UnresolvedAssetJobDefinition,
) -> dagster.ScheduleDefinition:
    """Builds the hourly schedule of one instance's ingest job."""

    @dagster.schedule(
        job=job,
        name=f"{instance.domain}_hourly_schedule",
        cron_schedule=instance.schedule_cron,
        execution_timezone=_constants.TIMEZONE,
        default_status=env_id.default_schedule_status,
    )
    def hourly_schedule(
        context: dagster.ScheduleEvaluationContext,
    ) -> dagster.RunRequest | dagster.SkipReason:
        """Hourly CreatorIQ pull that skips a tick while a run is still going.

        Two runs at once would share the API rate limit of the one key.
        """
        skip_reason = utils.skip_reason_if_job_running(context, job.name)
        return skip_reason or dagster.RunRequest()

    return hourly_schedule


all_assets = utils.AssetLoader(_constants.DOMAIN).load(ingest)
egc_assets = utils.AssetLoader(_constants.EGC_DOMAIN).load(ingest_egc)

creator_iq_job = _build_job(_constants.DOMAIN, all_assets)
creator_iq_egc_job = _build_job(_constants.EGC_DOMAIN, egc_assets)

creator_iq_hourly_schedule = _build_schedule(_constants.MAIN, creator_iq_job)
creator_iq_egc_hourly_schedule = _build_schedule(
    _constants.EGC, creator_iq_egc_job
)

defs = dagster.Definitions(
    assets=[*all_assets, *egc_assets],
    jobs=[creator_iq_job, creator_iq_egc_job],
    schedules=[creator_iq_hourly_schedule, creator_iq_egc_hourly_schedule],
)
