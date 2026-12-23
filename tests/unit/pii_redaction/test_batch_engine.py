# pylint: disable=protected-access
"""Tests for the shared batch engine (IO mocked)."""

from __future__ import annotations

from typing import Any
from unittest import mock

from sharkninja.common.pii_redaction import strategies
from sharkninja.pii_redaction import sources
from sharkninja.pii_redaction.assets import batch_engine


def _record(order: list[str], tag: str, result: Any) -> Any:
    """Records call ordering, returning ``result`` for use as a side_effect."""
    order.append(tag)
    return result


def test_num_batches_for() -> None:
    # ONE rule for both drivers: max(min(6, count), ceil(count / batch_size)).
    # Always 6 buckets when there are >=6 rows; more (never fewer) once the
    # per-bucket cap bites.
    """Num batches for."""
    assert batch_engine.num_batches_for(0, 10_000) == 0
    assert batch_engine.num_batches_for(3, 10_000) == 3  # min(6,3) floor
    assert batch_engine.num_batches_for(10_871, 10_000) == 6  # ~1.8k/bucket
    assert batch_engine.num_batches_for(60_000, 10_000) == 6  # 10k/bucket
    assert batch_engine.num_batches_for(60_001, 10_000) == 7  # cap adds one
    assert batch_engine.num_batches_for(130_000, 10_000) == 13  # run 6,6,1
    assert batch_engine.num_batches_for(500_000, 60_000) == 9  # cap dominates


def test_needs_analyzer() -> None:
    """Needs analyzer."""
    email = sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"]
    assert batch_engine.needs_analyzer(email) is True  # TEXTBODY__C TEXT
    hash_only = batch_engine.dataclasses.replace(
        email,
        columns={"OTHER": strategies.Strategy.HASH},
    )
    assert batch_engine.needs_analyzer(hash_only) is False


def _patch_plan_io(count: Any) -> Any:
    """Patch the Snowflake calls plan_specs makes (non-dry run)."""
    return (
        mock.patch.object(batch_engine.snowflake_io, "ensure_target_table"),
        mock.patch.object(
            batch_engine.snowflake_io, "table_exists", return_value=True
        ),
        mock.patch.object(
            batch_engine.snowflake_io, "count_rows", return_value=count
        ),
        mock.patch.object(
            batch_engine.snowflake_io,
            "merge_and_dropped_columns",
            return_value=(["ID__C", "TEXTBODY__C"], []),
        ),
    )


def _plan(cfg: Any, count: Any, **kw: Any) -> Any:
    conn = mock.MagicMock()
    ensure, t_exists, count_m, mcols = _patch_plan_io(count)
    options: dict[str, Any] = {
        "where": None,
        "merge_where": None,
        "full_refresh": False,
        "refresh_cache": False,
        "batch_size": 10_000,
        "dry_run": False,
    }
    options.update(kw)
    with t_exists, count_m, mcols, ensure as ensure_mock:
        specs = batch_engine.plan_specs(
            conn, cfg, batch_engine.PlanOptions(**options), mock.MagicMock()
        )
    return specs, ensure_mock


def test_plan_specs_enumerates_buckets() -> None:
    """Plans specs enumerates buckets."""
    cfg = sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"]
    # 24k @ cap 10k -> max(6 floor, ceil(24k/10k)=3) = 6 buckets (~4k each).
    specs, ensure_mock = _plan(cfg, 24_000)
    ensure_mock.assert_called_once()
    assert [s.bucket for s in specs] == [0, 1, 2, 3, 4, 5]
    assert all(s.num_batches == 6 for s in specs)
    assert all(s.table_key == "SF.EMAIL_MESSAGE" for s in specs)
    assert all(s.merge_columns == ["ID__C", "TEXTBODY__C"] for s in specs)
    assert all(s.needs_analyzer for s in specs)


def test_plan_specs_threads_refresh_cache() -> None:
    """Plans specs threads refresh cache."""
    cfg = sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"]
    specs, _ = _plan(cfg, 100, refresh_cache=True)
    assert specs and all(s.refresh_cache for s in specs)


def test_plan_specs_dry_run_skips_target_ddl() -> None:
    """Plans specs dry run skips target ddl."""
    cfg = sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"]
    conn = mock.MagicMock()
    with mock.patch.object(
        batch_engine.snowflake_io, "ensure_target_table"
    ) as ensure, mock.patch.object(
        batch_engine.snowflake_io, "table_exists", return_value=False
    ), mock.patch.object(
        batch_engine.snowflake_io, "count_rows", return_value=0
    ):
        batch_engine.plan_specs(
            conn,
            cfg,
            batch_engine.PlanOptions(
                where=None,
                merge_where=None,
                full_refresh=False,
                refresh_cache=False,
                batch_size=60_000,
                dry_run=True,
            ),
            mock.MagicMock(),
        )
    ensure.assert_not_called()


def test_plan_specs_fan_out_is_identical_for_both_drivers() -> None:
    # Same rule regardless of driver: always fan to the 6-worker floor; the cap
    # only ADDS buckets. The window is the only thing that differs by driver.
    """Plans specs fan out is identical for both drivers."""
    cfg = sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"]
    assert len(_plan(cfg, 50, batch_size=10_000)[0]) == 6  # floor
    assert (
        len(_plan(cfg, 130_000, batch_size=10_000)[0]) == 13
    )  # cap adds more


def test_plan_specs_empty_count_yields_nothing() -> None:
    """Plans specs empty count yields nothing."""
    cfg = sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"]
    specs, _ = _plan(cfg, 0)
    assert specs == []


def _spec(**kw: Any) -> batch_engine.BatchSpec:
    base: dict[str, Any] = {
        "table_key": "SF.EMAIL_MESSAGE",
        "target_table": "DATA_LAKE.PII_REDACTED.STG_SALESFORCE__EMAIL_MESSAGE",
        "where": None,
        "merge_where": None,
        "full_refresh": False,
        "refresh_cache": False,
        "num_batches": 2,
        "bucket": 0,
        "dry_run": False,
        "needs_analyzer": False,
        "merge_columns": ["ID__C", "TEXTBODY__C"],
    }
    base.update(kw)
    return batch_engine.BatchSpec(**base)


def test_audit_row_filter_scopes_by_write_time_and_bucket() -> None:
    # The audit scopes to the rows THIS batch wrote via the write-time audit
    # column (>= the pre-MERGE instant) AND its hash bucket — window-free, so it
    # works for every driver regardless of what the source watermark means.
    """Audit row filter scopes by write time and bucket."""
    cfg = sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"]
    spec = _spec(merge_where=None, num_batches=6, bucket=2)
    row_filter = batch_engine._audit_row_filter(
        cfg, spec, "2026-07-27T08:00:00+00:00"
    )
    assert "\"_LOADED_AT\" >= '2026-07-27T08:00:00+00:00'" in row_filter
    assert "MOD(ABS(HASH(" in row_filter and "= 2" in row_filter


def test_audit_row_filter_single_bucket_has_no_hash_predicate() -> None:
    """Audit row filter single bucket has no hash predicate."""
    cfg = sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"]
    spec = _spec(merge_where=None, num_batches=1, bucket=0)
    row_filter = batch_engine._audit_row_filter(
        cfg, spec, "2026-07-27T08:00:00+00:00"
    )
    assert row_filter == "\"_LOADED_AT\" >= '2026-07-27T08:00:00+00:00'"
    assert "MOD(" not in row_filter


def test_run_batch_reads_redacts_and_writes() -> None:
    """Run batch reads redacts and writes."""
    conn = mock.MagicMock()
    with mock.patch.object(
        batch_engine.snowflake_io,
        "read_batch",
        return_value=[{"ID__C": "1", "TEXTBODY__C": "hi"}],
    ) as read, mock.patch.object(
        batch_engine.redactor,
        "redact_rows",
        side_effect=lambda r, c, cache_conn=None, refresh_cache=False: r,
    ), mock.patch.object(
        batch_engine.snowflake_io, "write_batch", return_value=1
    ) as write:
        merged = batch_engine.run_batch(conn, _spec(), mock.MagicMock())
    read.assert_called_once()
    write.assert_called_once()
    assert merged == 1


def test_run_batch_dry_run_skips_write() -> None:
    """Run batch dry run skips write."""
    conn = mock.MagicMock()
    with mock.patch.object(
        batch_engine.snowflake_io,
        "read_batch",
        return_value=[{"ID__C": "1", "TEXTBODY__C": "hi"}],
    ), mock.patch.object(
        batch_engine.redactor,
        "redact_rows",
        side_effect=lambda r, c, cache_conn=None, refresh_cache=False: r,
    ), mock.patch.object(
        batch_engine.snowflake_io, "write_batch"
    ) as write:
        merged = batch_engine.run_batch(
            conn, _spec(dry_run=True), mock.MagicMock()
        )
    write.assert_not_called()
    assert merged == 0


def _capture_cache_conn(spec: Any) -> Any:
    conn = mock.MagicMock()
    captured = {}

    def fake_redact(
        rows: Any,
        _cfg: Any,
        cache_conn: Any = None,
        refresh_cache: Any = False,
    ) -> Any:
        """Fake redact."""
        captured["cache_conn"] = cache_conn
        captured["refresh_cache"] = refresh_cache
        return rows

    with mock.patch.object(
        batch_engine.engine, "ensure_ready"
    ), mock.patch.object(
        batch_engine.snowflake_io,
        "read_batch",
        return_value=[{"ID": "1", "TEXT": "hi"}],
    ), mock.patch.object(
        batch_engine.redactor, "redact_rows", side_effect=fake_redact
    ), mock.patch.object(
        batch_engine.snowflake_io, "write_batch", return_value=1
    ), mock.patch.object(
        batch_engine.audit, "assert_no_residual_pii"
    ):
        batch_engine.run_batch(conn, spec, mock.MagicMock())
    return conn, captured


def test_run_batch_passes_cache_conn_for_cache_enabled_table() -> None:
    # Zoom opts into caching (recurring boilerplate reuses fragments).
    """Run batch passes cache conn for cache enabled table."""
    conn, captured = _capture_cache_conn(
        _spec(
            table_key="ZOOM.INTERACTION_DETAILS",
            target_table="DATA_LAKE.PII_REDACTED.INTERACTION_DETAILS",
            needs_analyzer=True,
            refresh_cache=True,
        )
    )
    assert captured["cache_conn"] is conn
    assert captured["refresh_cache"] is True


def test_run_batch_cache_disabled_table_uses_no_cache_conn() -> None:
    # SF.EMAIL_MESSAGE opts OUT (unique bodies) -> no cache round-trips.
    """Run batch cache disabled table uses no cache conn."""
    _conn, captured = _capture_cache_conn(_spec(needs_analyzer=True))
    assert captured["cache_conn"] is None


def test_run_batch_dry_run_uses_no_cache_conn() -> None:
    """Run batch dry run uses no cache conn."""
    conn = mock.MagicMock()
    captured = {}

    def fake_redact(
        rows: Any, _cfg: Any, cache_conn: Any = None, **_kwargs: Any
    ) -> Any:
        """Fake redact."""
        captured["cache_conn"] = cache_conn
        return rows

    with mock.patch.object(
        batch_engine.engine, "ensure_ready"
    ), mock.patch.object(
        batch_engine.snowflake_io,
        "read_batch",
        return_value=[{"ID__C": "1", "TEXTBODY__C": "hi"}],
    ), mock.patch.object(
        batch_engine.redactor, "redact_rows", side_effect=fake_redact
    ), mock.patch.object(
        batch_engine.snowflake_io, "write_batch"
    ):
        batch_engine.run_batch(
            conn, _spec(needs_analyzer=True, dry_run=True), mock.MagicMock()
        )
    assert captured["cache_conn"] is None


def test_run_batch_audits_rows_it_wrote_scoped_by_write_time() -> None:
    # The defense-in-depth SQL audit runs for every analyzer batch, scoped to
    # the rows this batch wrote: AUDIT_COLUMN >= the pre-MERGE instant + bucket.
    """Run batch audits rows it wrote scoped by write time."""
    conn = mock.MagicMock()
    spec = _spec(needs_analyzer=True, num_batches=6, bucket=2)
    with mock.patch.object(
        batch_engine.engine, "ensure_ready"
    ), mock.patch.object(
        batch_engine.snowflake_io,
        "read_batch",
        return_value=[{"ID__C": "1", "TEXTBODY__C": "hi"}],
    ), mock.patch.object(
        batch_engine.redactor,
        "redact_rows",
        side_effect=lambda r, c, cache_conn=None, refresh_cache=False: r,
    ), mock.patch.object(
        batch_engine.snowflake_io,
        "current_timestamp",
        return_value="2026-07-27T08:00:00+00:00",
    ), mock.patch.object(
        batch_engine.snowflake_io, "write_batch", return_value=1
    ), mock.patch.object(
        batch_engine.audit, "assert_no_residual_pii"
    ) as auditor:
        batch_engine.run_batch(conn, spec, mock.MagicMock())
    auditor.assert_called_once()
    assert auditor.call_args.args[0] is conn
    row_filter = auditor.call_args.args[2]
    assert "\"_LOADED_AT\" >= '2026-07-27T08:00:00+00:00'" in row_filter
    assert "MOD(ABS(HASH(" in row_filter and "= 2" in row_filter


def test_run_batch_captures_write_time_before_the_merge() -> None:
    # The write-time floor MUST be captured before write_batch, so every row the
    # MERGE stamps (CURRENT_TIMESTAMP()) is >= it and falls inside the audit.
    """Run batch captures write time before the merge."""
    conn = mock.MagicMock()
    order: list[str] = []
    with mock.patch.object(
        batch_engine.engine, "ensure_ready"
    ), mock.patch.object(
        batch_engine.snowflake_io,
        "read_batch",
        return_value=[{"ID__C": "1", "TEXTBODY__C": "hi"}],
    ), mock.patch.object(
        batch_engine.redactor,
        "redact_rows",
        side_effect=lambda r, c, cache_conn=None, refresh_cache=False: r,
    ), mock.patch.object(
        batch_engine.snowflake_io,
        "current_timestamp",
        side_effect=lambda c: _record(
            order, "since", "2026-07-27T08:00:00+00:00"
        ),
    ), mock.patch.object(
        batch_engine.snowflake_io,
        "write_batch",
        side_effect=lambda *a, **k: _record(order, "write", 1),
    ), mock.patch.object(
        batch_engine.audit, "assert_no_residual_pii"
    ):
        batch_engine.run_batch(
            conn, _spec(needs_analyzer=True), mock.MagicMock()
        )
    assert order == ["since", "write"]


def test_run_batch_hash_only_batch_skips_audit() -> None:
    """Run batch hash only batch skips audit."""
    conn = mock.MagicMock()
    with mock.patch.object(
        batch_engine.snowflake_io,
        "read_batch",
        return_value=[{"ID__C": "1"}],
    ), mock.patch.object(
        batch_engine.redactor,
        "redact_rows",
        side_effect=lambda r, c, cache_conn=None, refresh_cache=False: r,
    ), mock.patch.object(
        batch_engine.snowflake_io, "write_batch", return_value=1
    ), mock.patch.object(
        batch_engine.audit, "assert_no_residual_pii"
    ) as auditor:
        batch_engine.run_batch(
            conn, _spec(needs_analyzer=False), mock.MagicMock()
        )
    auditor.assert_not_called()
