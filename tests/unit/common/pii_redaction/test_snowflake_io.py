# pylint: disable=protected-access
"""Tests for Snowflake SQL builders + batch IO (no live DB)."""

from __future__ import annotations

import dataclasses
import decimal
import math
from unittest import mock

import pytest

from sharkninja.common.pii_redaction import (
    _bulkload,
    _variant_json,
    config,
    snowflake_io,
    strategies,
)
from tests.unit.common.pii_redaction import _audit_helpers


def _cfg() -> config.TableRedactionConfig:
    return config.TableRedactionConfig(
        table_key="T",
        source_table="D.S.SRC",
        target_table="D.S.TGT",
        primary_key=("ID",),
        columns={"NAME": strategies.Strategy.HASH},
    )


def _variant_cfg() -> config.TableRedactionConfig:
    return config.TableRedactionConfig(
        table_key="T",
        source_table="D.S.SRC",
        target_table="D.S.TGT",
        primary_key=("ID",),
        columns={"ITEMS[].text": strategies.Strategy.TEXT},
    )


def test_build_ensure_target_sql() -> None:
    """Builds ensure target sql."""
    cs, ct, add_audit = snowflake_io.build_ensure_target_sql(_cfg())
    assert cs == "CREATE SCHEMA IF NOT EXISTS D.S"
    assert ct == "CREATE TABLE IF NOT EXISTS D.S.TGT LIKE D.S.SRC"
    # mandatory write-time audit column, idempotent on pre-existing targets
    assert add_audit == (
        'ALTER TABLE D.S.TGT ADD COLUMN IF NOT EXISTS "_LOADED_AT" TIMESTAMP_TZ'
    )


def test_ensure_target_table_enforces_not_null_on_audit_column() -> None:
    # The audit column is ADD-ed nullable (ADD COLUMN cannot carry a
    # non-constant DEFAULT / NOT NULL against existing rows), so ensure_target
    # enforces the constraint by: stamp any NULLs -> SET NOT NULL.
    """Ensure target table enforces not null on audit column."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    with mock.patch.object(
        snowflake_io, "table_exists", return_value=False
    ), mock.patch.object(snowflake_io, "_widen_redacted_columns"):
        snowflake_io.ensure_target_table(conn, _cfg())
    _audit_helpers.assert_audit_not_null_sequence(cursor)


def test_count_sql_incremental_has_anti_join() -> None:
    """Count sql incremental has anti join."""
    sql = snowflake_io.build_count_sql(_cfg(), None, full_refresh=False)
    assert sql.startswith('SELECT COUNT(DISTINCT "ID") FROM D.S.SRC s WHERE')
    assert 'NOT EXISTS (SELECT 1 FROM D.S.TGT t WHERE t."ID" = s."ID")' in sql


def test_count_sql_full_refresh_drops_anti_join() -> None:
    """Count sql full refresh drops anti join."""
    sql = snowflake_io.build_count_sql(_cfg(), "X = 1", full_refresh=True)
    assert sql == 'SELECT COUNT(DISTINCT "ID") FROM D.S.SRC s WHERE (X = 1)'


def test_count_sql_full_refresh_no_where_scans_all() -> None:
    """Count sql full refresh no where scans all."""
    sql = snowflake_io.build_count_sql(_cfg(), None, full_refresh=True)
    assert sql == 'SELECT COUNT(DISTINCT "ID") FROM D.S.SRC s'


def test_count_sizes_the_batches_from_keys_not_physical_copies() -> None:
    # The read collapses a repeated key to one row, so counting copies would
    # plan batches for work no read can return.
    """The working-set count is over distinct keys."""
    cfg = dataclasses.replace(_cfg(), primary_key=("ID", "PART"))
    sql = snowflake_io.build_count_sql(cfg, None, full_refresh=True)
    assert sql == 'SELECT COUNT(DISTINCT "ID", "PART") FROM D.S.SRC s'


def test_batch_select_has_bucket_window_and_anti_join() -> None:
    """Batch select has bucket window and anti join."""
    sql = snowflake_io.build_batch_select_sql(
        _cfg(),
        "TS >= '2025-01-01'",
        full_refresh=False,
        num_batches=4,
        bucket=2,
    )
    assert sql.startswith('SELECT "ID", "NAME", COUNT(*) OVER')
    assert "FROM D.S.SRC s WHERE" in sql
    assert "(TS >= '2025-01-01')" in sql
    assert 'NOT EXISTS (SELECT 1 FROM D.S.TGT t WHERE t."ID" = s."ID")' in sql
    assert 'MOD(ABS(HASH(s."ID")), 4) = 2' in sql


def test_batch_select_single_batch_has_no_bucket_predicate() -> None:
    """Batch select single batch has no bucket predicate."""
    sql = snowflake_io.build_batch_select_sql(
        _cfg(), None, full_refresh=True, num_batches=1, bucket=0
    )
    assert sql == (
        'SELECT "ID", "NAME", COUNT(*) OVER (PARTITION BY "ID") '
        'AS "_SRC_KEY_COPIES", HASH(s.*) AS "_SRC_ROW_HASH" '
        "FROM D.S.SRC s QUALIFY ROW_NUMBER() OVER "
        '(PARTITION BY "ID" ORDER BY "_SRC_ROW_HASH") = 1'
    )


def test_batch_merge_takes_redacted_from_staging_rest_from_source() -> None:
    """Batch merge takes redacted from staging rest from source."""
    sql = snowflake_io.build_batch_merge_sql(
        _cfg(), ["ID", "NAME", "EXTRA"], "D.S.STG", where=None
    )
    assert 'r."NAME" AS "NAME"' in sql
    assert 'src."EXTRA" AS "EXTRA"' in sql
    assert 'src."ID" AS "ID"' in sql
    # with where=None the staging joins a source projection on the key AND
    # the row identity — no re-applied window/bucket filter, since the join
    # already scopes the MERGE to the exact rows this batch redacted.
    assert (
        'FROM D.S.STG r JOIN (SELECT s.*, HASH(s.*) AS "_SRC_ROW_HASH" '
        'FROM D.S.SRC s) src ON src."ID" = r."ID" '
        'AND src."_SRC_ROW_HASH" = r."_SRC_ROW_HASH"' in sql
    )
    assert "MOD(" not in sql
    assert "WHERE" not in sql
    assert "MERGE INTO D.S.TGT t USING (" in sql
    assert 'ON t."ID" = v."ID"' in sql
    assert 't."NAME" = v."NAME"' in sql
    # _LOADED_AT is the managed write-time audit column: set on UPDATE, appended
    # to INSERT with CURRENT_TIMESTAMP() (never copied from source).
    assert 't."_LOADED_AT" = CURRENT_TIMESTAMP()' in sql
    assert 'INSERT ("ID", "NAME", "EXTRA", "_LOADED_AT")' in sql
    assert 'VALUES (v."ID", v."NAME", v."EXTRA", CURRENT_TIMESTAMP())' in sql


def test_batch_merge_pushes_stable_where_onto_source_for_pruning() -> None:
    """Batch merge pushes stable where onto source for pruning."""
    sql = snowflake_io.build_batch_merge_sql(
        _cfg(), ["ID", "NAME", "EXTRA"], "D.S.STG", where="TS >= '2025-01-01'"
    )
    # the business window is pushed onto the source subquery (aliased s) so
    # Snowflake prunes micro-partitions; joined to staging as ") src ON".
    assert (
        'JOIN (SELECT s.*, HASH(s.*) AS "_SRC_ROW_HASH" '
        "FROM D.S.SRC s WHERE (TS >= '2025-01-01')) src "
        'ON src."ID" = r."ID" '
        'AND src."_SRC_ROW_HASH" = r."_SRC_ROW_HASH"' in sql
    )
    # still NO resume anti-join and NO hash-bucket MOD in the MERGE.
    assert "MOD(" not in sql
    assert "NOT EXISTS" not in sql


def test_table_exists() -> None:
    """Table exists."""
    cursor = mock.MagicMock()
    cursor.fetchone.return_value = (1,)
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    assert snowflake_io.table_exists(conn, "DB.SCH.TBL") is True
    sql = str(cursor.execute.call_args.args[0])
    assert "DB.INFORMATION_SCHEMA.TABLES" in sql
    assert "TABLE_SCHEMA = 'SCH'" in sql
    assert "TABLE_NAME = 'TBL'" in sql


def test_build_staging_ddl_casts_variant_to_varchar() -> None:
    """Builds staging ddl casts variant to varchar."""
    scalar = snowflake_io.build_staging_ddl(_cfg(), "D.S.STG")
    # PK stays native; the redacted scalar column is cast to unbounded VARCHAR
    # in the DDL (so no per-batch ALTER widen is needed).
    assert scalar == (
        "CREATE OR REPLACE TRANSIENT TABLE D.S.STG AS "
        'SELECT "ID", CAST("NAME" AS VARCHAR) AS "NAME", '
        'HASH(s.*) AS "_SRC_ROW_HASH" '
        "FROM D.S.SRC s WHERE 1 = 0"
    )
    variant = snowflake_io.build_staging_ddl(_variant_cfg(), "D.S.STG")
    # VARIANT staged as VARCHAR to hold the bulk-loaded JSON text.
    assert 'TO_VARCHAR("ITEMS") AS "ITEMS"' in variant


def test_merge_joins_staging_on_the_identity_of_the_row_it_redacted() -> None:
    # The read stages ONE row per repeated key plus that row's identity; the
    # MERGE joins on the identity, so the columns it adds come from the very
    # row whose values were redacted. Matching on the key alone would let an
    # ad-hoc `where` (which scopes only the read) or a source change between
    # the two statements pair the staged values with a different row.
    """Merge joins staging on the identity of the row it redacted."""
    cfg = dataclasses.replace(_cfg(), watermark_column="TS")
    read = snowflake_io.build_batch_select_sql(
        cfg, None, full_refresh=True, num_batches=1, bucket=0
    )
    merge = snowflake_io.build_batch_merge_sql(
        cfg, ["ID", "NAME", "TS"], "D.S.STG", where=None
    )
    assert 'HASH(s.*) AS "_SRC_ROW_HASH"' in read
    assert read.endswith(
        'QUALIFY ROW_NUMBER() OVER (PARTITION BY "ID" '
        'ORDER BY "TS" DESC NULLS LAST, "_SRC_ROW_HASH") = 1'
    )
    assert 'src."_SRC_ROW_HASH" = r."_SRC_ROW_HASH"' in merge


def test_merge_collapses_identical_copies_but_not_differing_ones() -> None:
    # Identical copies share an identity and would both match the staged row,
    # re-creating the fan-out; rows that differ are left for the join to
    # discard, since they are not the row that was redacted.
    """Merge collapses identical copies but not differing ones."""
    merge = snowflake_io.build_batch_merge_sql(
        _cfg(), ["ID", "NAME"], "D.S.STG", where=None
    )
    assert 'PARTITION BY src."ID", src."_SRC_ROW_HASH"' in merge


def test_batch_read_reports_how_many_rows_shared_a_key() -> None:
    # The read hides the extra copies, so it carries the count out with it —
    # otherwise a non-unique source is absorbed without a trace.
    """Batch read reports how many rows shared a key."""
    sql = snowflake_io.build_batch_select_sql(
        _cfg(), None, full_refresh=True, num_batches=1, bucket=0
    )
    assert 'COUNT(*) OVER (PARTITION BY "ID") AS "_SRC_KEY_COPIES"' in sql


def test_dedupe_partitions_on_every_column_of_a_composite_key() -> None:
    """Dedupe partitions on every column of a composite key."""
    cfg = dataclasses.replace(
        _cfg(), primary_key=("ID", "PART"), watermark_column="TS"
    )
    sql = snowflake_io.build_batch_select_sql(
        cfg, None, full_refresh=True, num_batches=1, bucket=0
    )
    assert 'PARTITION BY "ID", "PART"' in sql


def test_dedupe_orders_by_the_row_hash_without_a_recency_column() -> None:
    # ROW_NUMBER needs an ORDER BY, and HASH(*) is deterministic across both
    # sides, so a config with neither watermark nor delta column still picks
    # the same single row twice.
    """Dedupe orders by the row hash without a recency column."""
    sql = snowflake_io.build_batch_select_sql(
        _cfg(), None, full_refresh=True, num_batches=1, bucket=0
    )
    assert 'ORDER BY "_SRC_ROW_HASH") = 1' in sql


def test_pop_duplicate_key_marker_strips_the_column_and_counts_the_hidden() -> (
    None
):
    """Pop duplicate key marker strips the column and counts the hidden."""
    rows = [
        {"ID": "1", "NAME": "x", "_SRC_KEY_COPIES": 2, "_SRC_ROW_HASH": 7},
        {"ID": "2", "NAME": "y", "_SRC_KEY_COPIES": 1},
        {"ID": "3", "NAME": "z", "_SRC_KEY_COPIES": 3},
    ]
    assert snowflake_io.pop_duplicate_key_marker(rows) == 3
    assert all("_SRC_KEY_COPIES" not in row for row in rows)
    # the identity column stays: it is staged and the MERGE joins on it
    assert rows[0]["_SRC_ROW_HASH"] == 7


def test_batch_merge_parse_jsons_variant_from_staging() -> None:
    """Batch merge parse jsons variant from staging."""
    sql = snowflake_io.build_batch_merge_sql(
        _variant_cfg(), ["ID", "ITEMS"], "D.S.STG", where=None
    )
    assert 'PARSE_JSON(r."ITEMS") AS "ITEMS"' in sql
    assert 'src."ID" AS "ID"' in sql


def test_staging_frame_serializes_variant_and_keeps_null() -> None:
    """Staging frame serializes variant and keeps null."""
    frame = snowflake_io._staging_frame(
        [
            {"ID": "1", "ITEMS": [{"text": "hi"}]},
            {"ID": "2", "ITEMS": None},
        ],
        ["ID", "ITEMS"],
        {"ITEMS"},
    )
    assert list(frame["ITEMS"]) == ['[{"text":"hi"}]', None]
    assert list(frame["ID"]) == ["1", "2"]


def test_count_rows_returns_int() -> None:
    """Count rows returns int."""
    cursor = mock.MagicMock()
    cursor.fetchone.return_value = (42,)
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    assert (
        snowflake_io.count_rows(conn, _cfg(), None, full_refresh=False) == 42
    )


def test_read_batch_parses_variant_columns() -> None:
    """Reads batch parses variant columns."""
    cursor = mock.MagicMock()
    cursor.description = [("ID",), ("ITEMS",)]
    cursor.fetchall.return_value = [("1", '[{"text": "hi"}]')]
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    rows = snowflake_io.read_batch(
        conn,
        _variant_cfg(),
        snowflake_io.ReadBatch(None, False, num_batches=1, bucket=0),
    )
    assert rows == [{"ID": "1", "ITEMS": [{"text": "hi"}]}]


def test_write_batch_bulk_loads_then_merges_and_drops() -> None:
    """Writes batch bulk loads then merges and drops."""
    cursor = mock.MagicMock()
    cursor.description = [("ID",), ("NAME",)]
    cursor.rowcount = 1
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor

    with mock.patch.object(_bulkload.pandas_tools, "write_pandas") as wp:
        wp.return_value = (True, 1, 1, mock.ANY)
        merged = snowflake_io.write_batch(
            conn,
            _cfg(),
            snowflake_io.WriteBatch(
                [{"ID": "1", "NAME": "M"}],
                ["ID", "NAME", "EXTRA"],
                None,
                num_batches=2,
                bucket=0,
            ),
            logger=mock.MagicMock(),
        )

    executed = " || ".join(
        str(c.args[0]) for c in cursor.execute.call_args_list
    )
    assert merged == 1
    assert "CREATE OR REPLACE TRANSIENT TABLE D.S.TGT__STG_" in executed
    assert "MERGE INTO D.S.TGT" in executed
    assert "DROP TABLE IF EXISTS D.S.TGT__STG_" in executed
    # bulk-loaded via write_pandas into the staging table (db/schema split)
    wp.assert_called_once()
    assert wp.call_args.kwargs["database"] == "D"
    assert wp.call_args.kwargs["schema"] == "S"
    assert wp.call_args.kwargs["table_name"].startswith("TGT__STG_")


def test_write_batch_warns_when_a_staged_row_no_longer_matches() -> None:
    # The MERGE joins on the row identity, so a source row rewritten between
    # the read and the MERGE drops out. That is recoverable, but a batch that
    # quietly shrinks must not look like a clean write.
    """A batch that merges fewer rows than it staged is reported."""
    cursor = mock.MagicMock()
    cursor.description = [("ID",), ("NAME",)]
    cursor.rowcount = 1
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    logger = mock.MagicMock()

    with mock.patch.object(_bulkload.pandas_tools, "write_pandas") as wp:
        wp.return_value = (True, 1, 2, mock.ANY)
        merged = snowflake_io.write_batch(
            conn,
            _cfg(),
            snowflake_io.WriteBatch(
                [{"ID": "1", "NAME": "a"}, {"ID": "2", "NAME": "b"}],
                ["ID", "NAME"],
                None,
                num_batches=2,
                bucket=0,
            ),
            logger=logger,
        )

    assert merged == 1
    logger.warning.assert_called_once()
    args = logger.warning.call_args.args
    assert args[4] == 2 and args[5] == 1  # staged 2, merged 1


def test_write_batch_uppercases_write_pandas_identifiers() -> None:
    # Unquoted DDL stores the staging table UPPER CASE; write_pandas quotes
    # identifiers, so a lower-case target must be upper-cased or the COPY
    # targets a non-existent table.
    """Writes batch uppercases write pandas identifiers."""

    cursor = mock.MagicMock()
    cursor.description = [("ID",), ("NAME",)]
    cursor.rowcount = 1
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    lower = dataclasses.replace(_cfg(), target_table="sn_dev.pii_redacted.tgt")
    with mock.patch.object(_bulkload.pandas_tools, "write_pandas") as wp:
        wp.return_value = (True, 1, 1, mock.ANY)
        snowflake_io.write_batch(
            conn,
            lower,
            snowflake_io.WriteBatch(
                [{"ID": "1", "NAME": "M"}],
                ["ID", "NAME"],
                None,
                num_batches=1,
                bucket=0,
            ),
            logger=mock.MagicMock(),
        )
    assert wp.call_args.kwargs["database"] == "SN_DEV"
    assert wp.call_args.kwargs["schema"] == "PII_REDACTED"
    assert wp.call_args.kwargs["table_name"].startswith("TGT__STG_")


def test_write_batch_empty_is_noop() -> None:
    """Writes batch empty is noop."""
    conn = mock.MagicMock()
    assert (
        snowflake_io.write_batch(
            conn,
            _cfg(),
            snowflake_io.WriteBatch([], [], None, 1, 0),
            logger=mock.MagicMock(),
        )
        == 0
    )
    conn.cursor.assert_not_called()


def test_dumps_variant_is_lossless_for_high_precision_numbers() -> None:
    """Dumps variant is lossless for high precision numbers."""

    raw = '{"score": 0.30000000000000004, "big": 1699999999.123456789}'
    parsed = _variant_json.loads(raw)
    assert isinstance(parsed["big"], decimal.Decimal)
    # round-trip must preserve the exact digits (no float drift)
    assert _variant_json.dumps(parsed["big"]) == "1699999999.123456789"


def test_dumps_variant_null_and_nested() -> None:
    """Dumps variant null and nested."""
    assert _variant_json.dumps(None) == "null"
    assert (
        _variant_json.dumps([{"a": None, "b": "x"}]) == '[{"a":null,"b":"x"}]'
    )


def test_loads_accepts_the_non_finite_numbers_snowflake_stores() -> None:
    """A VARIANT read from Snowflake can hold NaN, so ``loads`` accepts it."""
    assert math.isnan(_variant_json.loads('{"a":NaN}')["a"])
    with pytest.raises(ValueError):
        _variant_json.loads_strict('{"a":NaN}')


def test_read_batch_keeps_non_json_variant_string() -> None:
    """Reads batch keeps non json variant string."""
    cursor = mock.MagicMock()
    cursor.description = [("ID",), ("ITEMS",)]
    cursor.fetchall.return_value = [("1", "not json at all")]
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    rows = snowflake_io.read_batch(
        conn,
        _variant_cfg(),
        snowflake_io.ReadBatch(None, False, num_batches=1, bucket=0),
    )
    assert rows == [{"ID": "1", "ITEMS": "not json at all"}]


def test_merge_and_dropped_columns_intersects_source_and_target() -> None:
    """Merge and dropped columns intersects source and target."""
    src_cursor = mock.MagicMock()
    # _LOADED_AT present in source (the Zoom case) must NOT be copied — it is the
    # managed write-time audit column, set in the MERGE, not carried from source.
    src_cursor.description = [
        ("ID",),
        ("NAME",),
        ("NEW_SRC_COL",),
        ("_LOADED_AT",),
    ]
    tgt_cursor = mock.MagicMock()
    tgt_cursor.description = [
        ("ID",),
        ("NAME",),
        ("OLD_TGT_COL",),
        ("_LOADED_AT",),
    ]
    conn = mock.MagicMock()
    # merge_and_dropped_columns queries target first, then source
    conn.cursor.side_effect = [tgt_cursor, src_cursor]
    merge, dropped = snowflake_io.merge_and_dropped_columns(conn, _cfg())
    assert merge == ["ID", "NAME"]  # OLD_TGT_COL / _LOADED_AT excluded
    # NEW_SRC_COL is in source but absent from target -> dropped (schema drift)
    assert dropped == ["NEW_SRC_COL"]


def test_a_staged_key_name_the_source_already_uses_is_rejected() -> None:
    """A staged key name that is also a source column is rejected."""
    cursor = mock.MagicMock()
    cursor.description = [("DATA",), ("_KEY_DATA_ID",)]
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    with pytest.raises(ValueError, match="_KEY_DATA_ID"):
        snowflake_io.merge_and_dropped_columns(conn, _json_key_cfg())


def test_write_batch_bulk_loads_variant_frame() -> None:
    """Writes batch bulk loads variant frame."""
    cursor = mock.MagicMock()
    cursor.description = [("ID",), ("ITEMS",)]
    cursor.rowcount = 1
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    with mock.patch.object(_bulkload.pandas_tools, "write_pandas") as wp:
        wp.return_value = (True, 1, 1, mock.ANY)
        snowflake_io.write_batch(
            conn,
            _variant_cfg(),
            snowflake_io.WriteBatch(
                [{"ID": "1", "ITEMS": None}],
                ["ID", "ITEMS"],
                None,
                num_batches=1,
                bucket=0,
            ),
            logger=mock.MagicMock(),
        )
    frame = wp.call_args.args[1]
    # NULL VARIANT stays None (-> SQL NULL), never the JSON string 'null'.
    assert list(frame["ITEMS"]) == [None]


def test_set_session_utc_forces_utc() -> None:
    """Set session utc forces utc."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    snowflake_io.set_session_utc(conn)
    cursor.execute.assert_called_once_with(
        "ALTER SESSION SET TIMEZONE = 'UTC'"
    )


def test_a_key_inside_a_variant_is_read_and_staged_under_its_alias() -> None:
    """A key inside a VARIANT is read and staged under its alias."""
    key = '"DATA":id::STRING AS "_KEY_DATA_ID"'
    select = snowflake_io.build_batch_select_sql(
        _json_key_cfg(), None, False, 4, 1
    )
    assert select.startswith(f'SELECT {key}, "DATA", ')
    assert 'PARTITION BY "DATA":id::STRING)' in select
    assert 'MOD(ABS(HASH(s."DATA":id::STRING)), 4) = 1' in select
    assert 't."DATA":id::STRING = s."DATA":id::STRING' in select
    ddl = snowflake_io.build_staging_ddl(_json_key_cfg(), "D.S.STG")
    assert f'SELECT {key}, TO_VARCHAR("DATA") AS "DATA", ' in ddl


def test_a_key_inside_a_variant_joins_the_merge_on_its_alias() -> None:
    """A key inside a VARIANT joins the MERGE on its alias."""
    sql = snowflake_io.build_batch_merge_sql(
        _json_key_cfg(), ["DATA"], "D.S.STG", None
    )
    assert 'r."_KEY_DATA_ID" AS "_KEY_DATA_ID"' in sql
    assert 'src."DATA":id::STRING = r."_KEY_DATA_ID"' in sql
    assert 'ON t."DATA":id::STRING = v."_KEY_DATA_ID"' in sql
    # The key travels inside DATA, so only DATA is written back.
    assert 'INSERT ("DATA", "_LOADED_AT")' in sql


def _json_key_cfg() -> config.TableRedactionConfig:
    return config.TableRedactionConfig(
        table_key="T",
        source_table="D.S.SRC",
        target_table="D.S.TGT",
        primary_key=("DATA:id",),
        columns={"DATA:content.content": strategies.Strategy.TEXT},
    )
