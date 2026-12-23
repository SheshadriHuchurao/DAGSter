"""Recurring PII redaction with one partition for each source.

A source's watermark moves only when all of its batches succeed.
"""

import datetime as dt
from typing import Any, Iterator

import dagster_snowflake

import dagster
from sharkninja.common.pii_redaction import cache
from sharkninja.common.pii_redaction import config as recurring_config
from sharkninja.common.pii_redaction import engine, snowflake_io, watermark
from sharkninja.pii_redaction import _constants, sources
from sharkninja.pii_redaction.assets import batch_engine

# A failed source does not stop the other sources.
WATERMARK_KEYS = sorted(
    key
    for key, cfg in sources.REDACTION_CONFIGS.items()
    if cfg.watermark_column
)
RECURRING_PARTITIONS = dagster.StaticPartitionsDefinition(WATERMARK_KEYS)


class RecurringRunConfig(dagster.Config):
    """Optional inline config for one source-run (the source is the partition)."""

    batch_size: int = recurring_config.DEFAULT_BATCH_SIZE
    lookback_days: int = recurring_config.RECURRING_LOOKBACK_DAYS
    dry_run: bool = False


def validate_recurring_config(run_config: RecurringRunConfig) -> None:
    """Raises ``ValueError`` on an internally inconsistent recurring config."""
    if run_config.batch_size < 1:
        raise ValueError(
            f"batch_size must be positive; got {run_config.batch_size}"
        )
    if run_config.lookback_days < 0:
        raise ValueError(
            f"lookback_days must be >= 0; got {run_config.lookback_days}"
        )


def _plan_source(
    context: dagster.OpExecutionContext,
    key: str,
    run_config: RecurringRunConfig,
    connection: Any,
) -> "tuple[list[batch_engine.BatchSpec], dt.datetime | None]":
    """Resolves one source's watermark window and plan its batches.

    Returns ``(specs, high)`` where ``high`` is the instant to advance the
    watermark to on success (None => nothing to do / do not advance).
    """
    cfg = sources.REDACTION_CONFIGS[key]
    watermark.ensure_watermark_table(connection, cfg)
    last = watermark.read_watermark(connection, cfg)
    if last is None:
        # Unseeded source (first-ever run, no ad-hoc backfill): bootstrap from
        # yesterday rather than fail, so the schedule is self-starting. Older
        # rows are only covered by a separate ad-hoc backfill, same as before.
        last = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=1)
        context.log.info(
            "%s: watermark not seeded — bootstrapping from %s (today - 1 day)",
            key,
            last.isoformat(),
        )
    # Per-source lookback (cfg.lookback_days) is a FLOOR, not an override: a run
    # can always WIDEN the window (a manual reconciliation/backfill passing a
    # larger run_config.lookback_days must win), so take the max of the two.
    lookback = max(run_config.lookback_days, cfg.lookback_days or 0)
    low = (last - dt.timedelta(days=lookback)).isoformat()
    high = watermark.high_water(connection, cfg, low)
    if high is None:
        context.log.info(
            "%s: 0 changed rows since %s — nothing to redact, watermark "
            "unchanged",
            key,
            low,
        )
        return [], None
    # high_water is microsecond-precision (the connector truncates ns); the
    # source column may carry sub-microsecond precision, so an inclusive
    # `col <= high` would drop the true-max row. Use a +1us ceiling for the
    # window while still advancing the watermark to the observed `high`
    # (the next run's lookback re-includes it — a harmless idempotent overwrite).
    window_high = (high + dt.timedelta(microseconds=1)).isoformat()
    where = recurring_config.resolve_watermark_range(cfg, low, window_high)
    if (
        not run_config.dry_run
        and batch_engine.needs_analyzer(cfg)
        and cfg.cache_enabled
    ):
        cache.ensure_cache_table(
            connection, cache.cache_table(cfg.target_table)
        )
    specs = batch_engine.plan_specs(
        connection,
        cfg,
        batch_engine.PlanOptions(
            where=where,
            merge_where=None,  # mutable watermark: never prune MERGE source
            full_refresh=True,  # overwrite the window (re-redact edited rows)
            refresh_cache=False,
            batch_size=run_config.batch_size,
            dry_run=run_config.dry_run,
        ),
        context.log,
    )
    # Do not advance on a dry run (nothing was written).
    return specs, (None if run_config.dry_run else high)


@dagster.op(
    out={
        "specs": dagster.DynamicOut(batch_engine.BatchSpec),
        "high": dagster.Out(),
    }
)
def plan_recurring_batches(
    context: dagster.OpExecutionContext,
    config: RecurringRunConfig,  # pylint: disable=redefined-outer-name
    snowflake: dagster_snowflake.SnowflakeResource,
) -> "Iterator[dagster.DynamicOutput | dagster.Output]":
    """Plans this source's (the partition's) daily window; fan out its batches.

    Emits the batch specs (DynamicOut) plus the ``high`` to advance to, which
    flows past the collect to ``advance_watermark_op`` so the watermark only
    moves after every batch of THIS source succeeds.
    """
    validate_recurring_config(config)
    key = context.partition_key  # the source this run is for
    cfg = sources.REDACTION_CONFIGS[key]
    with snowflake.get_connection() as connection:
        snowflake_io.set_session_utc(connection)
        specs, high = _plan_source(context, key, config, connection)
    # Warm the analyzer only once there IS work. This op runs on every tick of
    # an hourly source, so warming it before planning cold-loads Presidio/spaCy
    # on every empty window. Still ahead of any batch, so a missing model fails
    # the run rather than a MERGE.
    if specs and batch_engine.needs_analyzer(cfg):
        engine.ensure_ready()
    for spec in specs:
        yield dagster.DynamicOutput(
            spec, output_name="specs", mapping_key=f"b{spec.bucket}"
        )
    yield dagster.Output(high, output_name="high")


@dagster.op
def advance_watermark_op(
    context: dagster.OpExecutionContext,
    high: "dt.datetime | None",
    counts: list[int],
    snowflake: dagster_snowflake.SnowflakeResource,
) -> int:
    """Advances this source's watermark — reached only if all its batches passed.

    Sits behind the ``collect`` fan-in, so a failed batch (after retries) fails
    this source's run and this op never runs, leaving the watermark untouched
    for the next run to retry the same window.
    """
    key = context.partition_key
    if high is not None:
        cfg = sources.REDACTION_CONFIGS[key]
        with snowflake.get_connection() as connection:
            snowflake_io.set_session_utc(connection)
            watermark.advance_watermark(connection, cfg, high)
    total = sum(counts)
    context.log.info(
        "%s: %s (%s rows across %s batches)",
        key,
        (
            f"watermark advanced to {high.isoformat()}"
            if high is not None
            else "watermark unchanged"
        ),
        total,
        len(counts),
    )
    return total


@dagster.graph_asset(
    group_name=_constants.GROUP_NAME, partitions_def=RECURRING_PARTITIONS
)
def recurring_pii_redaction() -> int:
    """Daily incremental redaction of one source's changed rows (per partition)."""
    # pylint: disable=no-member,no-value-for-parameter  # injected by @op decorator
    planned = plan_recurring_batches()
    counts = planned.specs.map(batch_engine.redact_batch).collect()
    return advance_watermark_op(planned.high, counts)
