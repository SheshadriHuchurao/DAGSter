"""Tests for the per-source watermark control table (no live Snowflake)."""

from __future__ import annotations

import dataclasses
import datetime as dt
from unittest import mock

from sharkninja.common.pii_redaction import config, strategies, watermark
from tests.unit.common.pii_redaction import _audit_helpers

_CFG = config.TableRedactionConfig(
    table_key="SF.EMAIL_MESSAGE",
    source_table="D.SALESFORCE.EMAIL_MESSAGE",
    target_table="D.SALESFORCE_REDACTED.EMAIL_MESSAGE",
    primary_key=("ID__C",),
    watermark_column="SYSTEMMODSTAMP__C",
    columns={"TEXTBODY__C": strategies.Strategy.TEXT},
)


def test_watermark_table_is_in_the_targets_redacted_schema() -> None:
    # per-schema: watermark lives beside the redacted target, not a shared schema
    """Watermark table is in the targets redacted schema."""
    assert watermark.watermark_table(_CFG).endswith(
        ".SALESFORCE_REDACTED.REDACTION_WATERMARK"
    )


def test_build_watermark_ddl_shape() -> None:
    """Builds watermark ddl shape."""
    ddl = watermark.build_watermark_ddl(_CFG)
    assert "CREATE TABLE IF NOT EXISTS" in ddl
    assert watermark.watermark_table(_CFG) in ddl
    assert "TABLE_KEY VARCHAR PRIMARY KEY" in ddl
    # offset-bearing type so the stored instant is session-tz-independent
    assert "WATERMARK_TS TIMESTAMP_TZ" in ddl
    assert "UPDATED_AT TIMESTAMP_NTZ" in ddl
    # mandatory audit column: NOT NULL with a write-time default on fresh tables
    assert (
        '"_LOADED_AT" TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP() NOT NULL' in ddl
    )


def test_ensure_creates_schema_then_table() -> None:
    """Ensure creates schema then table."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    watermark.ensure_watermark_table(conn, _CFG)
    calls = [c.args[0] for c in cursor.execute.call_args_list]
    schema_idx = next(
        i for i, c in enumerate(calls) if "CREATE SCHEMA IF NOT EXISTS" in c
    )
    table_idx = calls.index(watermark.build_watermark_ddl(_CFG))
    assert schema_idx < table_idx
    # audit column enforced NOT NULL: add nullable -> backfill -> SET NOT NULL
    _audit_helpers.assert_audit_not_null_sequence(cursor)


def test_read_watermark_returns_value_or_none() -> None:
    """Reads watermark returns value or none."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    ts = dt.datetime(2026, 7, 19, tzinfo=dt.timezone.utc)
    cursor.fetchone.return_value = (ts,)
    assert watermark.read_watermark(conn, _CFG) == ts
    sql = cursor.execute.call_args.args[0]
    assert "TABLE_KEY = 'SF.EMAIL_MESSAGE'" in sql
    cursor.fetchone.return_value = None
    assert watermark.read_watermark(conn, _CFG) is None


def test_high_water_sql_normalizes_to_utc_and_reads_max() -> None:
    """High water sql normalizes to utc and reads max."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    # CONVERT_TIMEZONE('UTC', ...) returns a NAIVE (NTZ) wall-clock
    cursor.fetchone.return_value = (dt.datetime(2026, 7, 19, 6, 14, 39),)
    cfg = _CFG
    got = watermark.high_water(conn, cfg, "2026-07-18T00:00:00+00:00")
    sql = cursor.execute.call_args.args[0]
    assert "MAX(CONVERT_TIMEZONE('UTC', \"SYSTEMMODSTAMP__C\"))" in sql
    assert "\"SYSTEMMODSTAMP__C\" >= '2026-07-18T00:00:00+00:00'" in sql
    # naive result is tagged UTC so downstream literals carry an offset
    assert got is not None
    assert got.tzinfo == dt.timezone.utc
    assert got == dt.datetime(2026, 7, 19, 6, 14, 39, tzinfo=dt.timezone.utc)


def test_high_water_none_when_no_rows() -> None:
    """High water none when no rows."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    cursor.fetchone.return_value = (None,)
    cfg = _CFG
    assert watermark.high_water(conn, cfg, "2026-07-18T00:00:00+00:00") is None


def test_high_water_appends_default_where() -> None:
    """High water appends default where."""

    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    cursor.fetchone.return_value = (None,)
    cfg = dataclasses.replace(
        _CFG,
        default_where="ISDELETED__C = FALSE",
    )
    watermark.high_water(conn, cfg, "2026-07-18T00:00:00+00:00")
    sql = cursor.execute.call_args.args[0]
    assert "AND (ISDELETED__C = FALSE)" in sql


def test_advance_watermark_upserts_offset_literal() -> None:
    """Advances watermark upserts offset literal."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    ts = dt.datetime(2026, 7, 19, 6, 14, 39, tzinfo=dt.timezone.utc)
    watermark.advance_watermark(conn, _CFG, ts)
    sql = cursor.execute.call_args.args[0]
    assert f"MERGE INTO {watermark.watermark_table(_CFG)}" in sql
    assert "'SF.EMAIL_MESSAGE'" in sql
    assert "TO_TIMESTAMP_TZ('2026-07-19T06:14:39+00:00')" in sql
    # max-guarded: only advances FORWARD (never regresses on a race)
    assert (
        "WHEN MATCHED AND s.WATERMARK_TS > t.WATERMARK_TS THEN UPDATE" in sql
    )
    assert "WHEN NOT MATCHED THEN INSERT" in sql
