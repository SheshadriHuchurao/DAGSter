"""Ad-hoc PII redaction asset — source-partitioned, dynamic-op fan-out.

Structurally identical to the recurring driver: the asset is partitioned by
source (``StaticPartitionsDefinition`` over the enabled config keys), so each
run redacts ONE source and Dagster runs/retries/monitors sources independently.
The ONLY difference from recurring is the row-selection window — here an
explicit ``where`` and/or a business-date range on ``delta_column`` (minus the
target anti-join for resumability), instead of a watermark range, and there is
no watermark to advance. Everything else — the shared engine, the 6-worker /
per-bucket-cap fan-out, the redaction cache, the residual audit — is the same.
"""

import dataclasses
from typing import Any, Iterator

import dagster_snowflake

import dagster
from sharkninja.common.pii_redaction import cache
from sharkninja.common.pii_redaction import config as redaction_config
from sharkninja.common.pii_redaction import engine, snowflake_io
from sharkninja.pii_redaction import _constants, sources
from sharkninja.pii_redaction.assets import batch_engine

# Each source runs separately, with its own 6 workers.
ADHOC_KEYS = sorted(
    key for key, cfg in sources.REDACTION_CONFIGS.items() if cfg.enabled
)
ADHOC_PARTITIONS = dagster.StaticPartitionsDefinition(ADHOC_KEYS)


def _resolve_cfg(
    table_key: str, run: redaction_config.RedactionRunConfig
) -> redaction_config.TableRedactionConfig:
    """Table config with an optional per-run target override applied."""
    cfg = sources.REDACTION_CONFIGS[table_key]
    if run.target_override:
        cfg = dataclasses.replace(cfg, target_table=run.target_override)
    return cfg


def plan_table_batches(
    connection: Any,
    cfg: redaction_config.TableRedactionConfig,
    run: redaction_config.RedactionRunConfig,
    logger: Any,
) -> list[batch_engine.BatchSpec]:
    """Resolves the ad-hoc window for one table and plans its batches.

    - where = business date window AND explicit ``where`` (the READ filter)
    - merge_where = ONLY the immutable date window: safe to prune the MERGE
      source, whereas a volatile explicit ``where`` could drop a staged row
      between read and merge (TOCTOU), so it is deliberately excluded there.

    The residual audit scopes itself to the rows this run wrote (the write-time
    audit column), so no window is threaded to it here.
    """
    window = redaction_config.resolve_window(cfg, run)
    return batch_engine.plan_specs(
        connection,
        cfg,
        batch_engine.PlanOptions(
            where=redaction_config.resolve_where(cfg, run),
            merge_where=window,
            full_refresh=run.full_refresh,
            refresh_cache=run.refresh_cache,
            batch_size=run.batch_size,
            dry_run=run.dry_run,
        ),
        logger,
    )


@dagster.op(out=dagster.DynamicOut(batch_engine.BatchSpec))
def plan_redaction_batches(
    context: dagster.OpExecutionContext,
    config: redaction_config.RedactionRunConfig,  # pylint: disable=redefined-outer-name
    snowflake: dagster_snowflake.SnowflakeResource,
) -> Iterator[dagster.DynamicOutput]:
    """Plans the ad-hoc window for this run's source (the partition); fan out.

    Mirrors the recurring plan op: verify the analyzer before any write
    (a missing model must fail loudly), ensure the redaction-cache table once
    (never on the hot per-batch path), then emit one dynamic output per bucket.
    """
    redaction_config.validate_run_config(config)
    key = context.partition_key  # the source this run is for
    cfg = _resolve_cfg(key, config)
    if batch_engine.needs_analyzer(cfg):
        engine.ensure_ready()
    with snowflake.get_connection() as connection:
        snowflake_io.set_session_utc(connection)
        if (
            not config.dry_run
            and batch_engine.needs_analyzer(cfg)
            and cfg.cache_enabled
        ):
            cache.ensure_cache_table(
                connection, cache.cache_table(cfg.target_table)
            )
        specs = plan_table_batches(connection, cfg, config, context.log)
    for spec in specs:
        yield dagster.DynamicOutput(spec, mapping_key=f"b{spec.bucket}")


@dagster.graph_asset(
    group_name=_constants.GROUP_NAME, partitions_def=ADHOC_PARTITIONS
)
def pii_redaction() -> int:
    """Redacted mirror of one source's historical/backfilled records (per partition)."""
    # pylint: disable=no-member,no-value-for-parameter  # injected by @op decorator
    specs = plan_redaction_batches()
    return batch_engine.summarize_redaction(
        specs.map(batch_engine.redact_batch).collect()
    )
