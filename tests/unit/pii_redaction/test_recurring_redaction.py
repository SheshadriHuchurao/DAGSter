# pylint: disable=protected-access
"""Tests for the watermark-driven, source-partitioned recurring driver."""

import datetime as dt
from typing import Any
from unittest import mock

import pytest

import dagster
from sharkninja.pii_redaction import sources
from sharkninja.pii_redaction.assets import batch_engine
from sharkninja.pii_redaction.assets import recurring_redaction as rr


def _cfg(**kw: Any) -> rr.RecurringRunConfig:
    return rr.RecurringRunConfig(
        **{"lookback_days": 1, "batch_size": 60_000, "dry_run": False, **kw}
    )


# --------------------------------------------------------------------------
# partitioning — one partition per watermark-eligible source, DERIVED from config
# --------------------------------------------------------------------------
def test_partitions_derived_from_config() -> None:
    """Partitions derived from config."""

    expected = sorted(
        k for k, c in sources.REDACTION_CONFIGS.items() if c.watermark_column
    )
    assert rr.WATERMARK_KEYS == expected
    assert expected  # both shipped configs carry a watermark column
    assert isinstance(
        rr.RECURRING_PARTITIONS, dagster.StaticPartitionsDefinition
    )
    assert rr.RECURRING_PARTITIONS.get_partition_keys() == expected


def test_asset_is_source_partitioned() -> None:
    """Asset is source partitioned."""
    asset = rr.recurring_pii_redaction
    assert asset.partitions_def is rr.RECURRING_PARTITIONS


# --------------------------------------------------------------------------
# config validation
# --------------------------------------------------------------------------
def test_validate_recurring_config_rejects_bad_values() -> None:
    """Validate recurring config rejects bad values."""
    with pytest.raises(ValueError):
        rr.validate_recurring_config(rr.RecurringRunConfig(batch_size=0))
    with pytest.raises(ValueError):
        rr.validate_recurring_config(rr.RecurringRunConfig(lookback_days=-1))
    rr.validate_recurring_config(rr.RecurringRunConfig())


# --------------------------------------------------------------------------
# _plan_source — the per-source window/plan core
# --------------------------------------------------------------------------
def _plan(
    key: Any = "SF.EMAIL_MESSAGE",
    cfg: Any = None,
    last: Any = "seeded",
    high: Any = "present",
) -> Any:
    """Run _plan_source with watermark + plan_specs mocked; return (specs,high)."""
    conn = mock.MagicMock()
    ctx = mock.MagicMock()
    last_ts = (
        dt.datetime(2026, 7, 19, tzinfo=dt.timezone.utc)
        if last == "seeded"
        else None
    )
    high_ts = (
        dt.datetime(2026, 7, 20, 6, 0, 0, tzinfo=dt.timezone.utc)
        if high == "present"
        else None
    )
    with mock.patch.object(
        rr.watermark, "ensure_watermark_table"
    ), mock.patch.object(
        rr.watermark, "read_watermark", return_value=last_ts
    ), mock.patch.object(
        rr.watermark, "high_water", return_value=high_ts
    ), mock.patch.object(
        rr.cache, "ensure_cache_table"
    ), mock.patch.object(
        rr.batch_engine, "plan_specs", return_value=["spec0", "spec1"]
    ) as plan_specs:
        result = rr._plan_source(ctx, key, cfg or _cfg(), conn)
    return result, plan_specs


def test_plan_source_unseeded_bootstraps_from_yesterday() -> None:
    """Unseeded source bootstraps ``last`` to yesterday instead of raising."""

    class _FrozenDatetime(dt.datetime):
        @classmethod
        def now(cls, tz: Any = None) -> "_FrozenDatetime":
            return cls(2026, 7, 20, 12, 0, 0, tzinfo=dt.timezone.utc)

    with mock.patch.object(rr.dt, "datetime", _FrozenDatetime):
        (specs, high), plan_specs = _plan(last="unseeded")
    assert specs == ["spec0", "spec1"]
    assert high == dt.datetime(2026, 7, 20, 6, 0, 0, tzinfo=dt.timezone.utc)
    options = plan_specs.call_args.args[2]
    # low = (now - 1d bootstrap) - lookback(1d, from _cfg()) = 2026-07-18T12:00
    assert "'2026-07-18T12:00:00+00:00'" in options.where


def test_plan_source_zero_rows_skips_and_no_advance() -> None:
    """Plans source zero rows skips and no advance."""
    (specs, high), plan_specs = _plan(high="absent")
    assert specs == [] and high is None
    plan_specs.assert_not_called()


def test_plan_source_builds_inclusive_window_and_overwrite_semantics() -> None:
    """Plans source builds inclusive window and overwrite semantics."""
    (specs, high), plan_specs = _plan()
    assert specs == ["spec0", "spec1"]
    # advances to the OBSERVED data high-water (not the +1us ceiling)
    assert high == dt.datetime(2026, 7, 20, 6, 0, 0, tzinfo=dt.timezone.utc)
    options = plan_specs.call_args.args[2]
    # window: low = last(07-19) - lookback(1) = 07-18
    assert (
        "\"SYSTEMMODSTAMP__C\" >= '2026-07-18T00:00:00+00:00'" in options.where
    )
    # upper bound is high + 1us (so a sub-microsecond max row is not dropped)
    assert (
        "\"SYSTEMMODSTAMP__C\" <= '2026-07-20T06:00:00.000001+00:00'"
        in options.where
    )
    # mutable watermark => no MERGE-source pruning (the audit scopes itself to
    # the rows it wrote via the write-time column, so no window is threaded in)
    assert options.merge_where is None
    assert not hasattr(options, "audit_where")
    assert options.full_refresh is True
    assert options.refresh_cache is False
    # fan-out is not a per-driver knob — plan_specs takes no fan_out arg
    assert not hasattr(options, "fan_out_workers")


def test_plan_source_dry_run_plans_but_does_not_advance() -> None:
    """Plans source dry run plans but does not advance."""
    (specs, high), plan_specs = _plan(cfg=_cfg(dry_run=True))
    assert specs == ["spec0", "spec1"]
    assert high is None  # never advance on a dry run
    assert plan_specs.call_args.args[2].dry_run is True


# --------------------------------------------------------------------------
# Dagster ops — partition_key wiring + the advance-on-success gate
# --------------------------------------------------------------------------
def test_plan_recurring_batches_uses_partition_key_and_emits_high() -> None:
    """Plans recurring batches uses partition key and emits high."""
    sf = mock.MagicMock()
    conn = mock.MagicMock()
    sf.get_connection.return_value.__enter__.return_value = conn
    ctx = dagster.build_op_context(partition_key="SF.EMAIL_MESSAGE")
    high = dt.datetime(2026, 7, 20, 6, tzinfo=dt.timezone.utc)

    def _bs(bucket: Any) -> batch_engine.BatchSpec:
        return batch_engine.BatchSpec(
            table_key="SF.EMAIL_MESSAGE",
            target_table="D.PII_REDACTED.T",
            where=None,
            merge_where=None,
            full_refresh=True,
            refresh_cache=False,
            num_batches=2,
            bucket=bucket,
            dry_run=False,
            needs_analyzer=True,
            merge_columns=["ID__C"],
        )

    specs = [_bs(0), _bs(1)]
    with mock.patch.object(
        rr, "_plan_source", return_value=(specs, high)
    ) as plan_source, mock.patch.object(
        rr.snowflake_io, "set_session_utc"
    ), mock.patch.object(
        rr.engine, "ensure_ready"
    ):
        outs = list(
            rr.plan_recurring_batches(
                ctx, rr.RecurringRunConfig(lookback_days=0), sf
            )
        )
    # the op resolves its source from the partition key, not config
    assert plan_source.call_args.args[1] == "SF.EMAIL_MESSAGE"
    dyn = [o for o in outs if isinstance(o, dagster.DynamicOutput)]
    high_out = [o for o in outs if isinstance(o, dagster.Output)]
    assert len(dyn) == 2  # one per planned spec
    assert high_out and high_out[0].value == high  # high flows past collect


@pytest.mark.parametrize("has_work", [True, False])
def test_analyzer_is_warmed_only_when_the_window_has_work(
    has_work: bool,
) -> None:
    # An hourly source plans on every tick, so warming Presidio before the row
    # count is known cold-loads spaCy 24x/day on an empty window.
    """Analyzer is warmed only when the window has work."""
    sf = mock.MagicMock()
    sf.get_connection.return_value.__enter__.return_value = mock.MagicMock()
    ctx = dagster.build_op_context(partition_key="SF.EMAIL_MESSAGE")
    specs = (
        [
            batch_engine.BatchSpec(
                table_key="SF.EMAIL_MESSAGE",
                target_table="D.PII_REDACTED.T",
                where=None,
                merge_where=None,
                full_refresh=True,
                refresh_cache=False,
                num_batches=1,
                bucket=0,
                dry_run=False,
                needs_analyzer=True,
                merge_columns=["ID__C"],
            )
        ]
        if has_work
        else []
    )
    with mock.patch.object(
        rr, "_plan_source", return_value=(specs, None)
    ), mock.patch.object(
        rr.snowflake_io, "set_session_utc"
    ), mock.patch.object(
        rr.engine, "ensure_ready"
    ) as ensure_ready:
        list(
            rr.plan_recurring_batches(
                ctx, rr.RecurringRunConfig(lookback_days=0), sf
            )
        )
    assert ensure_ready.called is has_work


def test_advance_watermark_op_advances_to_high_for_its_partition() -> None:
    """Advances watermark op advances to high for its partition."""
    conn = mock.MagicMock()
    sf = mock.MagicMock()
    sf.get_connection.return_value.__enter__.return_value = conn
    ctx = dagster.build_op_context(partition_key="SF.EMAIL_MESSAGE")
    high = dt.datetime(2026, 7, 20, 6, tzinfo=dt.timezone.utc)
    with mock.patch.object(
        rr.watermark, "advance_watermark"
    ) as advance, mock.patch.object(rr.snowflake_io, "set_session_utc"):
        total = rr.advance_watermark_op(ctx, high, [3, 4], sf)
    assert total == 7
    advance.assert_called_once_with(
        conn, sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"], high
    )


def test_advance_watermark_op_does_not_advance_when_high_is_none() -> None:
    # high is None (0 changed rows, or a failed/dry plan) -> watermark untouched
    # and no connection opened; this is the advance-on-success gate.
    """Advances watermark op does not advance when high is none."""
    sf = mock.MagicMock()
    ctx = dagster.build_op_context(partition_key="ZOOM.INTERACTION_DETAILS")
    with mock.patch.object(rr.watermark, "advance_watermark") as advance:
        total = rr.advance_watermark_op(ctx, None, [0], sf)
    assert total == 0
    advance.assert_not_called()
    sf.get_connection.assert_not_called()
