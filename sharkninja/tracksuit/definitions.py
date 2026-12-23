"""Dagster definitions for the Tracksuit pipeline.

A weekly schedule loads the oldest missing wave that every view has.
"""

import datetime

import dagster
from sharkninja.common import env_id, utils

from . import _api, _constants, _requests
from .assets import ingest

all_assets = utils.AssetLoader(_constants.DOMAIN).load(ingest)

# In-process, so that the steps run one at a time on the one rate limit.
tracksuit_job = utils.define_asset_job(
    _constants.DOMAIN,
    "ingest",
    all_assets,
    executor_def=dagster.in_process_executor,
)


@dagster.schedule(
    job=tracksuit_job,
    name="tracksuit_weekly_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.SCHEDULE_TIMEZONE,
    default_status=env_id.default_schedule_status,
)
def tracksuit_weekly_schedule(
    context: dagster.ScheduleEvaluationContext,
) -> dagster.RunRequest | dagster.SkipReason:
    """Requests one wave per tick, so that two runs never share the limit."""
    if env_id.environment != env_id.Environment.PROD:
        # A branch deployment has no loads, so it would reload every wave.
        return dagster.SkipReason("Tracksuit loads run in prod only")
    running = utils.skip_reason_if_job_running(context, tracksuit_job.name)
    if running:
        return running
    missing = missing_waves(context)
    if not missing:
        return dagster.SkipReason("Every wave so far is loaded")
    released = released_waves(context, missing[0][0], missing[-1][0])
    # A wave that at least one view never gets must not stop later waves.
    for wave, asset_keys in missing:
        if wave in released:
            skipped = [older for older, _ in missing if older < wave]
            if skipped:
                context.log.warning(
                    "Tracksuit waves %s are not out for every view", skipped
                )
            context.log.info(
                "Requesting wave %s for %d assets", wave, len(asset_keys)
            )
            return dagster.RunRequest(
                partition_key=wave, asset_selection=asset_keys
            )
    return dagster.SkipReason(
        "No missing wave is out for every view: "
        f"{[wave for wave, _ in missing]}"
    )


def missing_waves(
    context: dagster.ScheduleEvaluationContext,
) -> list[tuple[str, list[dagster.AssetKey]]]:
    """Each wave that an asset has not loaded, oldest first, with those assets.

    A run that failed half-way gets only its missing assets again.
    """
    waves = _constants.PARTITIONS_DEF.get_partition_keys(
        current_time=context.scheduled_execution_time
    )
    loaded = {
        asset.key: context.instance.get_materialized_partitions(asset.key)
        for asset in all_assets
    }
    missing = []
    for wave in waves:
        keys = [key for key, done in loaded.items() if wave not in done]
        if keys:
            missing.append((wave, keys))
    return missing


def released_waves(
    context: dagster.ScheduleEvaluationContext, first_wave: str, last_wave: str
) -> set[str]:
    """The waves in a range that every view has funnel rows for.

    One call per view, in parallel, keeps the tick short.
    """
    client = _api.Client(
        dagster.EnvVar(_constants.TOKEN_ENV_VAR).get_value() or "",
        context.log,
        max_attempts=_constants.PROBE_ATTEMPTS,
        timeout_seconds=_constants.PROBE_TIMEOUT_SECONDS,
    )
    views = client.get(_constants.VIEWS_PATH).get("items") or []
    if not views:
        # The ingest fails on no views too. A skip would hide lost access.
        raise dagster.Failure("Tracksuit returned no category views")
    window = _requests.Window(
        datetime.date.fromisoformat(first_wave),
        datetime.date.fromisoformat(last_wave),
    )
    # Parallel calls keep the tick inside its time limit.
    bodies = client.fetch(
        [_requests.release_probe(str(view["id"]), window) for view in views],
        workers=len(views),
    )
    waves_per_view = [
        {
            _requests.period_date(item.get("period_start"))
            for item in body.get("items") or []
        }
        for body in bodies
    ]
    return {wave for wave in set.intersection(*waves_per_view) if wave}


defs = dagster.Definitions(
    assets=all_assets,
    jobs=[tracksuit_job],
    schedules=[tracksuit_weekly_schedule],
)
