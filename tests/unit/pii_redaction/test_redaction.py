# pylint: disable=protected-access
"""Tests for the ad-hoc redaction driver (delegates to batch_engine)."""

from __future__ import annotations

from unittest import mock

import dagster
from sharkninja.common.pii_redaction import config
from sharkninja.pii_redaction import sources
from sharkninja.pii_redaction.assets import redaction


def test_plan_redaction_batches_uses_partition_key() -> None:
    """Plans redaction batches uses partition key."""
    sf = mock.MagicMock()
    conn = mock.MagicMock()
    sf.get_connection.return_value.__enter__.return_value = conn
    ctx = dagster.build_op_context(partition_key="SF.EMAIL_MESSAGE")
    with mock.patch.object(
        redaction, "plan_table_batches", return_value=[]
    ) as plan_table, mock.patch.object(
        redaction.snowflake_io, "set_session_utc"
    ), mock.patch.object(
        redaction.engine, "ensure_ready"
    ):
        outs = list(
            redaction.plan_redaction_batches(
                ctx, config.RedactionRunConfig(), sf
            )
        )
    # the ad-hoc op resolves its source from the partition key (no table_keys)
    assert plan_table.call_args.args[1].table_key == "SF.EMAIL_MESSAGE"
    assert not outs


def test_asset_is_source_partitioned() -> None:
    # One partition per enabled source, DERIVED from config (same as recurring).
    """Asset is source partitioned."""
    part = redaction.pii_redaction.partitions_def
    assert isinstance(part, dagster.StaticPartitionsDefinition)
    assert part.get_partition_keys() == redaction.ADHOC_KEYS
    assert redaction.ADHOC_KEYS  # both shipped configs are enabled


def test_resolve_cfg_applies_target_override() -> None:
    """Resolves cfg applies target override."""
    run = config.RedactionRunConfig(
        target_override="SN_DEV.PII_REDACTED.SCRATCH",
    )
    cfg = redaction._resolve_cfg("SF.EMAIL_MESSAGE", run)
    assert cfg.target_table == "SN_DEV.PII_REDACTED.SCRATCH"
    # source is untouched by the override
    assert cfg.source_table.endswith("STG_SALESFORCE__EMAIL_MESSAGE")


def test_resolve_cfg_without_override_keeps_default_target() -> None:
    """Resolves cfg without override keeps default target."""
    run = config.RedactionRunConfig()
    cfg = redaction._resolve_cfg("SF.EMAIL_MESSAGE", run)
    assert cfg.target_table.endswith(
        "SALESFORCE_REDACTED.STG_SALESFORCE__EMAIL_MESSAGE"
    )


def test_plan_table_batches_resolves_window_and_delegates() -> None:
    # The ad-hoc driver resolves the READ where (window AND explicit) and the
    # MERGE-source merge_where (window ONLY), then hands them to plan_specs.
    """Plans table batches resolves window and delegates."""
    cfg = sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"]
    run = config.RedactionRunConfig(
        start_date="2026-07-01",
        end_date="2026-07-05",
        refresh_cache=True,
        batch_size=12_345,
    )
    conn = mock.MagicMock()
    with mock.patch.object(
        redaction.batch_engine, "plan_specs", return_value=[]
    ) as plan_specs:
        redaction.plan_table_batches(conn, cfg, run, mock.MagicMock())
    options = plan_specs.call_args.args[2]
    # window on delta_column is in BOTH; the merge_where is window-ONLY
    assert "\"MESSAGEDATE__C\" >= '2026-07-01'" in options.where
    assert options.merge_where == options.where  # no explicit where here
    assert options.refresh_cache is True
    assert options.batch_size == 12_345
    assert options.full_refresh is False
    assert options.dry_run is False


def test_plan_table_batches_merge_where_excludes_explicit_where() -> None:
    # An explicit `where` joins the READ filter but NOT the MERGE-source
    # pruning predicate (volatile -> TOCTOU-unsafe on the merge side).
    """Plans table batches merge where excludes explicit where."""
    cfg = sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"]
    run = config.RedactionRunConfig(
        start_date="2026-07-01",
        where="TEXTBODY__C IS NOT NULL",
    )
    conn = mock.MagicMock()
    with mock.patch.object(
        redaction.batch_engine, "plan_specs", return_value=[]
    ) as plan_specs:
        redaction.plan_table_batches(conn, cfg, run, mock.MagicMock())
    options = plan_specs.call_args.args[2]
    assert "TEXTBODY__C IS NOT NULL" in options.where
    assert "TEXTBODY__C IS NOT NULL" not in options.merge_where
    assert "\"MESSAGEDATE__C\" >= '2026-07-01'" in options.merge_where
