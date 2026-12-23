"""Dagster definitions for the standalone PII redaction domain."""

import datetime as dt

import dagster
from sharkninja.common import division, env_id, utils
from sharkninja.pii_redaction import _constants, sources
from sharkninja.pii_redaction.assets import recurring_redaction, redaction

_DOMAIN = division.DomainName("pii_redaction")

# Fan-out batches run as parallel steps; cap concurrency at MAX_WORKERS
# (single-sourced with the batch-planning fan-out in batch_engine.py via
# _constants). The executor is set on each JOB (via utils.define_asset_job's
# executor_def) so it survives the root Definitions.merge, which forbids more
# than one Definitions-level executor.
_executor = dagster.multiprocess_executor.configured(
    {"max_concurrent": _constants.MAX_WORKERS}
)

# Ad-hoc backfill job (whole-table / date-range / explicit-where redaction).
# Launched manually per source-partition; there is deliberately no schedule —
# ad-hoc runs are an operator action (historical backfill / reconciliation).
_redaction_job = utils.define_asset_job(
    _DOMAIN, "adhoc", [redaction.pii_redaction], executor_def=_executor
)

# Recurring daily incremental job (watermark window per run, per source).
_recurring_job = utils.define_asset_job(
    _DOMAIN,
    "recurring",
    [recurring_redaction.recurring_pii_redaction],
    executor_def=_executor,
)


# ONE schedule PER SOURCE THAT SETS A CADENCE (schedule_cron): the
# Salesforce sources, hourly. Zoom sets no cron — it is driven by the load
# sensor further down. Each fires a single RunRequest for its own
# source-partition, so sources run/retry/monitor independently. The run_key is
# HOUR-granular so an hourly schedule never dedupes ticks to one/day (a
# day-granular key would silently drop 23 of 24 hourly runs), while a daily
# schedule still gets a unique key per fire. A per-partition concurrency tag
# serializes same-source runs so an overrun hourly SF run cannot race the next
# tick's MERGE/watermark-advance. Status follows the repo-wide env_id default
# (RUNNING in prod and branch deployments, STOPPED for local dev) so the code
# matches the enabled state in the UI instead of drifting from it. An unseeded
# source self-bootstraps from yesterday on its first run (recurring_redaction
# ._plan_source), so the one-time historical ad-hoc backfill is recommended
# but not required before a source goes live.
def _run_request(key: str, stamp: str) -> dagster.RunRequest:
    """One source-partition RunRequest, deduped on ``stamp``.

    The per-partition concurrency tag serializes same-source runs.

    A failed run retries automatically because neither trigger re-attempts one:
    a schedule waits for its next tick and a load sensor waits for the next
    materialisation, which for a daily source can be a day away and for a
    stalled source never arrives. The job is idempotent — it MERGEs a window
    that starts at ``watermark - lookback`` and only advances the watermark
    once the redaction op has succeeded — so re-running it costs a repeated
    window rather than risking double-redaction or a skipped slice.
    """
    return dagster.RunRequest(
        partition_key=key,
        run_key=f"{key}:{stamp}",
        tags={
            "dagster/concurrency_key": f"pii_redaction:{key}",
            "dagster/max_retries": str(_constants.RUN_RETRIES),
            "dagster/retry_strategy": "FROM_FAILURE",
        },
    )


def recurring_run_request(
    key: str, scheduled_time: dt.datetime
) -> dagster.RunRequest:
    """The RunRequest a source's schedule fires for one tick (pure/testable).

    HOUR-granular run_key so an hourly schedule is never deduped to one/day.
    """
    return _run_request(key, scheduled_time.strftime("%Y-%m-%dT%H"))


def _make_recurring_schedule(
    key: str, cron: str
) -> dagster.ScheduleDefinition:
    """Builds the per-source recurring schedule for partition ``key``."""

    def _execution_fn(
        context: dagster.ScheduleEvaluationContext,
    ) -> dagster.RunRequest:
        return recurring_run_request(key, context.scheduled_execution_time)

    return dagster.ScheduleDefinition(
        name=f"recurring_pii_{key.replace('.', '_').lower()}_schedule",
        job=_recurring_job,
        cron_schedule=cron,
        execution_timezone="UTC",
        default_status=env_id.default_schedule_status,
        execution_fn=_execution_fn,
    )


_recurring_schedules = []
for _key in recurring_redaction.WATERMARK_KEYS:
    _cron = sources.REDACTION_CONFIGS[_key].schedule_cron
    if _cron:  # recurring-eligible sources set a cadence
        _recurring_schedules.append(_make_recurring_schedule(_key, _cron))


# A load can start hours late, so a cron can run before the data arrives. The
# sensor starts the run after the load. The lookback covers a missed day.
def load_run_request(
    key: str, load_run_id: str, materialised_at_epoch: float
) -> dagster.RunRequest:
    """The RunRequest a source's load sensor fires (pure/testable).

    Keyed on the load's run id — one redaction per source-load RUN, not per
    clock hour. An hour-granular key would collapse a retry or re-run of the
    load into the first key and defer those rows to the next load, which is
    the delay this sensor exists to remove. Replay of an already-seen event is
    prevented by the sensor cursor, so the run_key only has to tell loads
    apart; several partitions materialised by one load run share a key and
    correctly collapse to a single watermark-windowed redaction.

    A RUNLESS materialisation — one reported by hand from the UI — carries the
    empty run id ``dagster._core.storage.tags.RUNLESS_RUN_ID``, so fall back to
    the event timestamp. Without this every manually reported event would key
    to ``load-`` and only the first would ever run.
    """
    stamp = load_run_id or f"manual-{materialised_at_epoch:.3f}"
    return _run_request(key, f"load-{stamp}")


def _make_load_sensor(
    key: str, asset_key: str
) -> dagster.AssetSensorDefinition:
    """The load-driven sensor for partition ``key``."""

    def _evaluation_fn(
        context: dagster.SensorEvaluationContext,
        asset_event: dagster.EventLogEntry,
    ) -> "dagster.RunRequest | dagster.SkipReason":
        # Dagster binds these two parameters BY POSITION, not by name or
        # annotation (get_asset_sensor_param_names), so reordering them still
        # type-checks and still lints while breaking every tick at runtime.
        # test_definitions evaluates this sensor for real to pin the order.
        in_production = env_id.environment == env_id.Environment.PROD
        if not context.cursor and not in_production:
            # First tick after this sensor appears in a deployment. An empty
            # cursor means "no after_storage_id", so Dagster hands us the
            # newest materialisation EVER recorded rather than a new one.
            # Outside production, firing on it would launch a real redaction
            # (Snowflake MERGE plus Presidio warm-up) on every branch
            # deployment within minutes of the code location loading — branch
            # deployments run sensors (only DEV defaults to STOPPED). Dagster
            # advances the cursor from this tick's event whether we request a
            # run or skip, so skipping just adopts the current position and the
            # next genuine load fires normally.
            #
            # PRODUCTION deliberately does NOT skip. The cursor is empty there
            # exactly once — at rollout, the day this source still has no
            # working trigger — and after that only if an operator resets it.
            # Skipping then defers that load's rows to the following load,
            # which is the delay this sensor exists to remove. The run is
            # idempotent (a MERGE over watermark - lookback, with the watermark
            # advanced only once it succeeds), so a catch-up that turns out to
            # be redundant costs one repeated window and nothing else.
            return dagster.SkipReason(
                f"Adopting the current materialisation position for {key} "
                "without redacting; the next load fires a run."
            )
        return load_run_request(key, asset_event.run_id, asset_event.timestamp)

    return dagster.asset_sensor(
        name=f"recurring_pii_{key.replace('.', '_').lower()}_sensor",
        asset_key=dagster.AssetKey(asset_key),
        job=_recurring_job,
        # Ticking every ~30s (the daemon default) turns a partition backfill
        # into one redaction run per tick, each a full multiprocess Presidio
        # pass over the same watermark window, serialized behind the
        # per-partition concurrency tag for hours. A wider interval collapses
        # far more of those materialisations into one tick, and one tick can
        # only ever produce one run.
        minimum_interval_seconds=_constants.LOAD_SENSOR_INTERVAL_SECONDS,
        default_status=env_id.default_sensor_status,
    )(_evaluation_fn)


_load_sensors = []
for _key in recurring_redaction.WATERMARK_KEYS:
    _asset_key = sources.REDACTION_CONFIGS[_key].source_asset_key
    if _asset_key:  # load-driven sources name the asset they follow
        _load_sensors.append(_make_load_sensor(_key, _asset_key))


defs = dagster.Definitions(
    assets=[
        redaction.pii_redaction,
        recurring_redaction.recurring_pii_redaction,
    ],
    jobs=[_redaction_job, _recurring_job],
    schedules=_recurring_schedules,
    sensors=_load_sensors,
)
