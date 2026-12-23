"""Driver-agnostic batch engine shared by the ad-hoc and recurring assets.

Both assets fan out one hash-bucket batch per Dagster dynamic step, redact it
through the shared Presidio/redactor pipeline (memoized in the persistent
redaction cache), MERGE it into the target, and audit the merged rows for
residual PII. The ONLY difference between the drivers is how the row-selection
window (``where`` / ``merge_where`` / ``full_refresh``) is
resolved; everything below is identical for both, so the leak-safety guarantees
(strict analyzer, cache, residual audit) hold uniformly.
"""

import dataclasses
import math
from typing import Any

import dagster_snowflake

import dagster
from sharkninja.common import utils
from sharkninja.common.pii_redaction import (
    audit,
    config,
    engine,
    redactor,
    snowflake_io,
    strategies,
)
from sharkninja.pii_redaction import _constants, sources

_q = utils.quote_snowflake_identifier


# A flat data-transfer record: every field is one independent value run_batch
# needs to execute a batch (identity, window, flags, slice, columns). The count
# is inherent to a DTO, not a splittable code smell — grouping would only nest
# the same fields — so the threshold is a false positive here.
@dataclasses.dataclass
class BatchSpec:  # pylint: disable=too-many-instance-attributes
    """One hash-bucket batch of work for a single table."""

    table_key: str
    target_table: str
    where: "str | None"  # full filter (window + explicit) — for the READ
    # window-only predicate safe to prune the MERGE SOURCE (immutable per row).
    # The volatile explicit `where` and a mutable recurring watermark are both
    # deliberately excluded (recurring passes None — see its plan docstring).
    merge_where: "str | None"
    full_refresh: bool
    # Overwrite existing redaction-cache entries with a fresh redaction.
    refresh_cache: bool
    num_batches: int
    bucket: int
    dry_run: bool
    needs_analyzer: bool
    # Source-target column intersection, computed once per table.
    merge_columns: list[str]


@dataclasses.dataclass(frozen=True)
class PlanOptions:
    """Resolved row-selection window + run flags for planning a table.

    ``where`` is the READ filter (window AND explicit predicate); ``merge_where``
    is the immutable window-only predicate safe to prune the MERGE source.
    """

    where: "str | None"
    merge_where: "str | None"
    full_refresh: bool
    refresh_cache: bool
    batch_size: int
    dry_run: bool


def num_batches_for(count: int, batch_size: int) -> int:
    """Number of hash-bucket batches for ``count`` rows (0 when empty).

    ONE rule for both drivers (ad-hoc and recurring run the identical engine and
    differ ONLY by their row-selection window, never by fan-out):

        max( min(MAX_WORKERS, count),  ceil(count / batch_size) )

    Two properties at once, whatever the row count:
      • Always spread across the full worker pool — ``min(MAX_WORKERS, count)``
        gives ``MAX_WORKERS`` (=6) buckets whenever there are at least that many
        rows, so no run ever collapses onto a single worker.
      • Buckets TARGET ``batch_size`` — ``ceil(count / batch_size)`` adds MORE
        buckets once 6 × batch_size is not enough, sizing each bucket to
        roughly ``batch_size`` rows. This is a target, not a hard ceiling:
        buckets are assigned by ``MOD(HASH(primary_key), num_batches)``, and
        hash distribution is never perfectly even, so an individual bucket can
        land somewhat above ``batch_size`` near a multiple-of-``batch_size``
        row count. Extra buckets beyond ``MAX_WORKERS`` are not "extra
        workers": the multiprocess executor runs MAX_WORKERS at a time, so
        bucket 7+ simply run in the next wave.

    e.g. (batch_size 10k, pool 6): 3 → 3 buckets; 10,871 → 6 buckets (~1.8k
    each); 60k → 6 buckets (~10k each, hash-skew permitting); 130k → 13
    buckets of ~10k (run 6, 6, 1).
    """
    if count <= 0:
        return 0
    return max(
        min(_constants.MAX_WORKERS, count), math.ceil(count / batch_size)
    )


def needs_analyzer(cfg: config.TableRedactionConfig) -> bool:
    """True when the table redacts any free-text column (needs Presidio)."""
    return any(
        strategy
        in (strategies.Strategy.TEXT, strategies.Strategy.TEXT_ASSIGNEE)
        for strategy in cfg.columns.values()
    )


def plan_specs(
    connection: Any,
    cfg: config.TableRedactionConfig,
    options: PlanOptions,
    logger: Any,
) -> list[BatchSpec]:
    """Sizes the work and enumerates batch specs for one table.

    Driver-agnostic: the caller supplies only the resolved row-selection window
    (``options.where`` for the read, ``options.merge_where`` for MERGE-source
    pruning). The residual audit needs no window from the caller — it scopes
    itself to the rows this run wrote via the write-time audit column. Fan-out
    is identical for every driver (see ``num_batches_for``). On a real run the
    target is ensured first; a ``dry_run`` performs no DDL but otherwise
    previews the SAME working set a real run would process. When the target
    does not exist the anti-join is skipped (the whole window is the
    remainder), so ``full_refresh`` is forced on.
    """
    # The anti-join needs the target to exist; when it does not (never-run
    # table, or a dry_run that created nothing) the incremental remainder
    # equals the whole window, so skipping the anti-join is both safe and
    # gives an accurate preview. ensure_target_table returns whether the target
    # pre-existed, avoiding a redundant existence query on real runs.
    if not options.dry_run:
        target_exists = snowflake_io.ensure_target_table(connection, cfg)
    else:
        target_exists = snowflake_io.table_exists(connection, cfg.target_table)
    effective_full_refresh = options.full_refresh or not target_exists
    count = snowflake_io.count_rows(
        connection, cfg, options.where, effective_full_refresh
    )
    batches = num_batches_for(count, options.batch_size)
    columns: list[str] = []
    if not options.dry_run:
        columns, dropped = snowflake_io.merge_and_dropped_columns(
            connection, cfg
        )
        if dropped:
            logger.warning(
                "%s: %s source column(s) absent from the target and NOT "
                "copied (schema drift): %s. Recreate the target to include "
                "them.",
                cfg.table_key,
                len(dropped),
                dropped,
            )
    logger.info(
        "%s: %s rows to redact -> %s batches (size %s, full_refresh=%s, "
        "dry_run=%s)",
        cfg.table_key,
        count,
        batches,
        options.batch_size,
        effective_full_refresh,
        options.dry_run,
    )
    return [
        BatchSpec(
            table_key=cfg.table_key,
            target_table=cfg.target_table,
            where=options.where,
            merge_where=options.merge_where,
            full_refresh=effective_full_refresh,
            refresh_cache=options.refresh_cache,
            num_batches=batches,
            bucket=bucket,
            dry_run=options.dry_run,
            needs_analyzer=needs_analyzer(cfg),
            merge_columns=columns,
        )
        for bucket in range(batches)
    ]


def _audit_row_filter(
    cfg: config.TableRedactionConfig, spec: BatchSpec, since: str
) -> str:
    """Predicate over the TARGET selecting exactly the rows this batch wrote.

    Scopes the residual-PII audit by the write-time audit column
    (``AUDIT_COLUMN >= since``, ``since`` captured just before this batch's
    MERGE) AND the same hash-bucket MOD over the primary key that
    ``read_batch`` used. The audit column is set to ``CURRENT_TIMESTAMP()`` on
    every inserted/updated row, so ``>= since`` matches this run's writes and
    excludes rows an earlier run wrote — regardless of whether the source
    watermark column means the same thing on the redacted target (it does not
    for Zoom, whose ``_LOADED_AT`` the target overwrites with write-time).

    This both fixes the recurring driver (a source-load-time window would never
    match the target's write-time column) and stops an incremental ad-hoc run
    from re-flagging older, superseded rows it did not write this run.
    """
    parts = [f"{_q(snowflake_io.AUDIT_COLUMN)} >= '{since}'"]
    if spec.num_batches > 1:
        keys = ", ".join(
            snowflake_io.key_expression(k) for k in cfg.primary_key
        )
        parts.append(
            f"MOD(ABS(HASH({keys})), {spec.num_batches}) = {spec.bucket}"
        )
    return " AND ".join(parts)


def run_batch(connection: Any, spec: BatchSpec, logger: Any) -> int:
    """Reads, redacts, and MERGEs one batch; returns rows merged (0 on dry_run).

    Runs in a worker subprocess under the multiprocess executor, so it
    verifies the analyzer HERE (its own process cache is cold) before any
    text redaction — a missing model must fail loudly, never write
    unredacted PII. After the MERGE, a residual-PII audit scans the rows this
    batch wrote and raises on any leak — 0-leaks is enforced, not assumed.
    """
    # Force UTC so LTZ columns / bare literals never resolve in the account's
    # session default (America/Los_Angeles).
    snowflake_io.set_session_utc(connection)
    if spec.needs_analyzer:
        engine.ensure_ready()
    cfg = dataclasses.replace(
        sources.REDACTION_CONFIGS[spec.table_key],
        target_table=spec.target_table,
    )
    rows = snowflake_io.read_batch(
        connection,
        cfg,
        snowflake_io.ReadBatch(
            spec.where, spec.full_refresh, spec.num_batches, spec.bucket
        ),
    )
    # The read already collapsed a repeated primary key to one row, which keeps
    # a non-unique source from fanning out through the MERGE — but silently.
    # Report what it absorbed: counts and column names only, never row content.
    hidden = snowflake_io.pop_duplicate_key_marker(rows)
    if hidden:
        logger.warning(
            "%s: batch %s/%s read %s row(s) that repeat a primary key; the "
            "source is not unique on (%s). One row per key is redacted and "
            "the rest are dropped — fix the source.",
            spec.table_key,
            spec.bucket,
            spec.num_batches,
            hidden,
            ", ".join(cfg.primary_key),
        )
    # A real run memoizes the expensive free-text redaction in a persistent
    # Snowflake cache keyed on (text, extras); a dry_run stays fully
    # side-effect free and takes the non-cached path (cache_conn=None), which
    # is byte-for-byte identical output. The cache table is ensured once in the
    # plan op, not here — this hot fan-out path must not re-issue the DDL.
    # Tables whose text is near-unique opt out (cfg.cache_enabled=False) so we
    # skip the cache round-trips entirely.
    use_cache = not spec.dry_run and spec.needs_analyzer and cfg.cache_enabled
    cache_conn = connection if use_cache else None
    redacted = redactor.redact_rows(
        rows, cfg, cache_conn=cache_conn, refresh_cache=spec.refresh_cache
    )
    if spec.dry_run:
        logger.info(
            "dry_run %s batch %s/%s: %s rows redacted, not written",
            spec.table_key,
            spec.bucket,
            spec.num_batches,
            len(rows),
        )
        return 0
    # Capture the write-time floor BEFORE the MERGE so the post-merge audit can
    # scope to exactly the rows this batch writes (their AUDIT_COLUMN is stamped
    # CURRENT_TIMESTAMP() during the MERGE, i.e. >= this instant).
    since = snowflake_io.current_timestamp(connection)
    merged = snowflake_io.write_batch(
        connection,
        cfg,
        snowflake_io.WriteBatch(
            redacted,
            spec.merge_columns,
            spec.merge_where,
            spec.num_batches,
            spec.bucket,
        ),
        logger,
    )
    # Defense in depth. The PREVENTIVE in-memory audit (strategies.apply_text)
    # already validated this batch's redacted output BEFORE it was cached or
    # MERGEd, so this post-merge SQL scan is a secondary check. It scopes to the
    # rows this batch just wrote (AUDIT_COLUMN >= since + this hash bucket), so
    # it never re-flags older rows this run did not write and works uniformly
    # for every driver and window.
    if spec.needs_analyzer:
        # Scope the scan to columns actually written (source-target
        # intersection): a configured text column absent from a pre-existing
        # target is skipped rather than crashing on an invalid identifier.
        audit.assert_no_residual_pii(
            connection,
            cfg,
            _audit_row_filter(cfg, spec, since),
            present_columns=set(spec.merge_columns),
        )
    return merged


@dagster.op
def redact_batch(
    context: dagster.OpExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    spec: BatchSpec,
) -> int:
    """Redacts + MERGE a single batch.

    No automatic op-level retry: a post-MERGE audit failure means this
    batch's rows are already committed (Snowflake autocommit), so a retry
    would re-read and re-MERGE an incremental (``full_refresh=False``) spec
    against a target that already has this batch's rows -- not a safe
    at-least-once replay. This holds for a MANUAL re-run too: simply
    re-triggering the same (incremental) spec anti-joins the already-present,
    still-leaking rows away and reports success without ever re-auditing
    them. Recovery is: fix the underlying cause (a recognizer gap, typically),
    then re-run with ``full_refresh=True`` -- or otherwise widen the window to
    include those rows -- so they are actually re-redacted and re-audited,
    same as the other sporadic-failure retries elsewhere in this codebase are
    reserved for transient API errors, not data-shape issues.
    """
    with snowflake.get_connection() as connection:
        return run_batch(connection, spec, context.log)


@dagster.op
def summarize_redaction(
    context: dagster.OpExecutionContext, counts: list[int]
) -> int:
    """Logs the total across all batches; asset value is the total merged."""
    total = sum(counts)
    context.log.info(
        "Redaction complete: %s rows merged across %s batches",
        total,
        len(counts),
    )
    return total
