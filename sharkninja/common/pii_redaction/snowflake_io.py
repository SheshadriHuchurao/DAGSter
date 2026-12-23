"""Snowflake read + MERGE-write for the redaction library.

Design (correctness-critical): only the primary key and the columns that are
actually redacted are pulled into Python. Every other column — unconfigured
ARRAY/VARIANT/OBJECT, timestamps, high-precision numbers — is copied straight
from source to target in SQL, so it can neither crash on semi-structured
binding nor drift on a Python round-trip.

Work is sliced into hash buckets so batches are disjoint and cover the whole
working set. The working set is the (optional) delta window minus rows already
present in the target (skipped for resumability), unless ``full_refresh``.
Each batch is an independent read -> redact -> stage -> MERGE unit that commits
on its own, so a failed run resumes by re-deriving "what's left" from the
target table (the anti-join), never from run memory.
"""

from __future__ import annotations

import dataclasses
import uuid
from typing import Any, Final

import pandas as pd
from snowflake.connector import errors

from sharkninja.common import utils
from sharkninja.common.pii_redaction import _bulkload, _variant_json, config

_q = utils.quote_snowflake_identifier


# Mandatory load-audit column on every table this domain writes. Records when
# the REDACTED row was written (not the source-load time), set to
# CURRENT_TIMESTAMP() on every MERGE. Managed here, never copied from source.
AUDIT_COLUMN = "_LOADED_AT"


@dataclasses.dataclass(frozen=True)
class ReadBatch:
    """One hash-bucket batch to read: window + resume flag + bucket slice."""

    where: "str | None"
    full_refresh: bool
    num_batches: int
    bucket: int


@dataclasses.dataclass(frozen=True)
class WriteBatch:
    """One batch's redacted rows plus the columns + slice needed to MERGE them.

    ``all_columns`` is the source-target intersection (computed once per table
    in the planner) — the MERGE copies exactly these. ``where`` is the
    MERGE-source prune predicate (window-only; see ``build_batch_merge_sql``).
    """

    rows: list[dict[str, Any]]
    all_columns: list[str]
    where: "str | None"
    num_batches: int
    bucket: int


def pop_duplicate_key_marker(rows: list[dict[str, Any]]) -> int:
    """Strips the key-copies marker off ``rows``; returns the rows it hid.

    The read already collapsed a repeated key to one row, so the marker is the
    only evidence left that the source was not unique. Returning the count lets
    the caller say so out loud instead of silently absorbing upstream breakage.
    The row-identity column is deliberately kept: it is staged, and the MERGE
    joins on it.
    """
    hidden = 0
    for row in rows:
        copies = row.pop(SOURCE_KEY_COPIES_COLUMN, 1)
        hidden += int(copies) - 1 if copies else 0
    return hidden


def current_timestamp(connection: Any) -> str:
    """Server ``CURRENT_TIMESTAMP()`` as an ISO literal (session is UTC).

    Captured BEFORE a batch's MERGE so the residual audit can scope to exactly
    the rows that MERGE wrote: every inserted/updated row is stamped
    ``AUDIT_COLUMN = CURRENT_TIMESTAMP()`` at merge time, which is >= this
    value. Scoping the audit by ``AUDIT_COLUMN >= <this>`` therefore covers
    this run's writes and nothing older — driver-agnostic and immune to the
    watermark-column meaning differing between source and redacted target
    (e.g. Zoom's ``_LOADED_AT``, which the target overwrites with write-time).
    """
    cursor = connection.cursor()
    cursor.execute("SELECT CURRENT_TIMESTAMP()")
    return cursor.fetchone()[0].isoformat()


def set_session_utc(connection: Any) -> None:
    """Forces the Snowflake session to UTC.

    The ``SnowflakeResource`` sets no timezone, so the session inherits the
    account default (``America/Los_Angeles``). That would render/compare
    ``TIMESTAMP_LTZ`` columns (e.g. SF ``SYSTEMMODSTAMP__C``) and bare literals
    in LA time. Every connection this domain opens calls this first so all
    window math, MERGE, audit, and watermark reads/writes are UTC.
    """
    connection.cursor().execute("ALTER SESSION SET TIMEZONE = 'UTC'")


def _variant_base_columns(cfg: config.TableRedactionConfig) -> set[str]:
    """Top-level columns holding a redacted VARIANT path (``[]`` or ``:``)."""
    names: set[str] = set()
    for path in cfg.columns:
        column, leaf = config.parse_column_path(path)
        if leaf is not None:
            names.add(column)
    return names


def _redacted_top_columns(cfg: config.TableRedactionConfig) -> list[str]:
    """Ordered, de-duplicated top-level columns touched by redaction."""
    ordered: list[str] = []
    for path in cfg.columns:
        column, _leaf = config.parse_column_path(path)
        if column not in ordered:
            ordered.append(column)
    return ordered


def _select_columns(cfg: config.TableRedactionConfig) -> list[str]:
    """Primary key + redacted top columns (the only columns read to Python)."""
    columns = [config.key_alias(k) for k in cfg.primary_key]
    for column in _redacted_top_columns(cfg):
        if column not in columns:
            columns.append(column)
    return columns


def key_expression(key: str, alias: "str | None" = None) -> str:
    """SQL for a primary key's value on a table aliased ``alias``.

    A VARIANT key is cast to STRING, so the number 1 matches the string "1".
    """
    prefix = f"{alias}." if alias else ""
    column, leaf = config.parse_column_path(key)
    if leaf is None:
        return f"{prefix}{_q(key)}"
    return f"{prefix}{_q(column)}:{leaf}::STRING"


def _key_expressions(
    cfg: config.TableRedactionConfig, alias: "str | None" = None
) -> str:
    """Comma-joined key expressions, for a PARTITION BY / HASH / DISTINCT."""
    return ", ".join(key_expression(k, alias) for k in cfg.primary_key)


def _derived_key_projections(
    cfg: config.TableRedactionConfig,
) -> dict[str, str]:
    """``alias -> "expression AS alias"`` for each key held inside a VARIANT."""
    return {
        config.key_alias(
            k
        ): f"{key_expression(k)} AS {_q(config.key_alias(k))}"
        for k in cfg.primary_key
        if config.key_alias(k) != k
    }


def _select_items(cfg: config.TableRedactionConfig) -> list[str]:
    """SELECT-list items reading ``_select_columns`` from the source."""
    derived = _derived_key_projections(cfg)
    return [derived.get(c, _q(c)) for c in _select_columns(cfg)]


def _schema_of(fully_qualified: str) -> str:
    """The ``DATABASE.SCHEMA`` prefix of a fully-qualified table name."""
    parts = fully_qualified.split(".")
    if len(parts) != 3:
        raise ValueError(
            f"Expected DATABASE.SCHEMA.TABLE, got {fully_qualified!r}"
        )
    return ".".join(parts[:2])


def build_ensure_target_sql(
    cfg: config.TableRedactionConfig,
) -> tuple[str, str, str]:
    """(create-schema, create-table-LIKE-source, add-audit-column) DDL.

    The target is created LIKE source, so it does not necessarily carry the
    mandatory ``_LOADED_AT`` audit column (SF's source has none; Zoom's carries
    a source-load ``_LOADED_AT`` we deliberately overwrite with write-time).
    ADD COLUMN IF NOT EXISTS makes it present and idempotent on both.
    """
    create_schema = (
        f"CREATE SCHEMA IF NOT EXISTS {_schema_of(cfg.target_table)}"
    )
    create_table = (
        f"CREATE TABLE IF NOT EXISTS {cfg.target_table} "
        f"LIKE {cfg.source_table}"
    )
    add_audit = (
        f"ALTER TABLE {cfg.target_table} "
        f"ADD COLUMN IF NOT EXISTS {_q(AUDIT_COLUMN)} TIMESTAMP_TZ"
    )
    return create_schema, create_table, add_audit


def _scalar_redacted_columns(cfg: config.TableRedactionConfig) -> list[str]:
    """Redacted scalar (non-VARIANT) columns, whatever the strategy.

    Their redacted value can be longer than the source value — a 64-char
    SHA-256 digest (HASH) or a placeholder like ``<PERSON>`` that exceeds a
    short original (TEXT). Both can overflow a narrow source VARCHAR.
    """
    cols: list[str] = []
    for path in cfg.columns:
        column, leaf = config.parse_column_path(path)
        if leaf is None:
            cols.append(column)
    return cols


def _table_columns(connection: Any, table: str) -> list[str]:
    """Column names of ``table``, in source order.

    Assumes the table exists — every caller resolves it only after
    ``ensure_target_table`` has created the target, so a missing table is a
    programming error and the ``SELECT * ... WHERE 1 = 0`` probe is allowed to
    raise rather than masking it.
    """
    cursor = connection.cursor()
    cursor.execute(f"SELECT * FROM {table} WHERE 1 = 0")
    return [c[0] for c in cursor.description]


def _widen_redacted_columns(
    connection: Any, cfg: config.TableRedactionConfig, table: str
) -> None:
    """Widens redacted scalar columns to unbounded VARCHAR.

    A redacted value (SHA-256 digest, or a ``<PERSON>``-style placeholder)
    can exceed the source column's declared width. SET DATA TYPE VARCHAR
    only grows the column. Only columns that exist on ``table`` are altered,
    and one that cannot be widened (e.g. a non-text type) is left alone
    rather than aborting the run — the subsequent insert fails loudly if it
    is genuinely incompatible.
    """
    present = set(_table_columns(connection, table))
    cursor = connection.cursor()
    for column in _scalar_redacted_columns(cfg):
        if column not in present:
            continue
        try:
            cursor.execute(
                f"ALTER TABLE {table} ALTER COLUMN {_q(column)} "
                f"SET DATA TYPE VARCHAR"
            )
        except errors.ProgrammingError:
            # A column that cannot be widened (e.g. a non-text type) is left
            # alone; a genuinely incompatible insert then fails loudly later.
            pass


def table_exists(connection: Any, fully_qualified: str) -> bool:
    """True if the fully-qualified DATABASE.SCHEMA.TABLE exists."""
    parts = fully_qualified.split(".")
    if len(parts) != 3:
        raise ValueError(
            f"Expected DATABASE.SCHEMA.TABLE, got {fully_qualified!r}"
        )
    # Unquoted-created identifiers are stored UPPER-CASE in INFORMATION_SCHEMA,
    # so compare the schema/table LITERALS upper-cased — otherwise a lower-case
    # target_override always reports "does not exist" and defeats anti-join
    # resumability. (The database in identifier position is case-insensitive.)
    database, schema, table = (part.upper() for part in parts)
    cursor = connection.cursor()
    cursor.execute(
        f"SELECT COUNT(*) FROM {database}.INFORMATION_SCHEMA.TABLES "
        f"WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table}'"
    )
    return int(cursor.fetchone()[0]) > 0


def ensure_target_table(
    connection: Any, cfg: config.TableRedactionConfig
) -> bool:
    """Creates the target (schema + table LIKE source) and widen redacted columns.

    Returns whether the target ALREADY EXISTED before this call, so the caller
    can decide resumability without a second existence query.

    Widening covers every redacted SCALAR column whatever its strategy (HASH
    digests AND ``<PERSON>``-style TEXT placeholders can both overflow a narrow
    source VARCHAR) — see ``_widen_redacted_columns``.

    Schema drift is handled at MERGE time by copying only the columns common
    to source and target (see ``merge_and_dropped_columns``), so a widened
    upstream schema never references a target column that does not exist.
    """
    create_schema, create_table, add_audit = build_ensure_target_sql(cfg)
    already_existed = table_exists(connection, cfg.target_table)
    cursor = connection.cursor()
    cursor.execute(create_schema)
    cursor.execute(create_table)
    cursor.execute(add_audit)
    # Enforce NOT NULL on the mandatory audit column. It is added nullable
    # (ADD COLUMN cannot carry a non-constant DEFAULT / NOT NULL against
    # existing rows), so stamp any unstamped rows then set the constraint.
    # Every MERGE writes CURRENT_TIMESTAMP(), so steady-state rows are covered
    # and the backfill is a no-op on a target this pipeline created.
    cursor.execute(
        f"UPDATE {cfg.target_table} SET {_q(AUDIT_COLUMN)} = "
        f"CURRENT_TIMESTAMP() WHERE {_q(AUDIT_COLUMN)} IS NULL"
    )
    cursor.execute(
        f"ALTER TABLE {cfg.target_table} "
        f"ALTER COLUMN {_q(AUDIT_COLUMN)} SET NOT NULL"
    )
    # Widen every run, not just on create: a pre-existing target (e.g. a
    # target_override pointing at a table created LIKE a narrow source) also
    # needs its redacted scalar columns unbounded, or the MERGE's 64-char digest
    # / placeholder overflows. SET DATA TYPE VARCHAR only grows and is a no-op
    # once already unbounded, so the repeat ALTER (once per run, not per batch)
    # is cheap.
    _widen_redacted_columns(connection, cfg, cfg.target_table)
    return already_existed


def merge_and_dropped_columns(
    connection: Any, cfg: config.TableRedactionConfig
) -> tuple[list[str], list[str]]:
    """(columns in both tables, source columns missing from the target).

    Raises if a staged VARIANT key name is also a source column.
    """
    target_cols = set(_table_columns(connection, cfg.target_table))
    source_cols = _table_columns(connection, cfg.source_table)
    clashes = sorted(set(_derived_key_projections(cfg)) & set(source_cols))
    if clashes:
        raise ValueError(
            f"{cfg.table_key}: staged key name(s) {clashes} are also source "
            "columns"
        )
    # AUDIT_COLUMN is managed here (set to write-time in the MERGE), never
    # copied from source — exclude it from both the copy set and the drift
    # report even when the source happens to carry it (e.g. Zoom's _LOADED_AT).
    merge = [c for c in source_cols if c in target_cols and c != AUDIT_COLUMN]
    dropped = [
        c for c in source_cols if c not in target_cols and c != AUDIT_COLUMN
    ]
    return merge, dropped


def _anti_join_predicate(cfg: config.TableRedactionConfig) -> str:
    """NOT EXISTS predicate skipping source rows already in the target."""
    on = " AND ".join(
        f"{key_expression(k, 't')} = {key_expression(k, 's')}"
        for k in cfg.primary_key
    )
    return f"NOT EXISTS (SELECT 1 FROM {cfg.target_table} t WHERE {on})"


def _row_filter(
    cfg: config.TableRedactionConfig,
    where: "str | None",
    full_refresh: bool,
    num_batches: "int | None" = None,
    bucket: "int | None" = None,
) -> "str | None":
    """The full WHERE body for a batch/count over source aliased ``s``.

    Combines the business ``where``, the resume anti-join (unless
    ``full_refresh``), and the hash-bucket slice (when batching).
    """
    parts: list[str] = []
    if where:
        parts.append(f"({where})")
    if not full_refresh:
        parts.append(_anti_join_predicate(cfg))
    if num_batches and num_batches > 1 and bucket is not None:
        keys = _key_expressions(cfg, "s")
        parts.append(f"MOD(ABS(HASH({keys})), {num_batches}) = {bucket}")
    if not parts:
        return None
    return " AND ".join(parts)


def build_count_sql(
    cfg: config.TableRedactionConfig, where: "str | None", full_refresh: bool
) -> str:
    """COUNT of the working set (window minus already-redacted rows).

    Counts KEYS, not rows: the batch read collapses a repeated key to one row,
    so counting physical copies would size the fan-out for work that will never
    be read — a key repeated a million times would plan a hundred batches, of
    which one can return anything while the rest still scan the source.
    """
    keys = _key_expressions(cfg)
    filt = _row_filter(cfg, where, full_refresh)
    sql = f"SELECT COUNT(DISTINCT {keys}) FROM {cfg.source_table} s"
    if filt:
        sql += f" WHERE {filt}"
    return sql


def count_rows(
    connection: Any,
    cfg: config.TableRedactionConfig,
    where: "str | None",
    full_refresh: bool,
) -> int:
    """Number of rows the run will process for this table."""
    cursor = connection.cursor()
    cursor.execute(build_count_sql(cfg, where, full_refresh))
    return int(cursor.fetchone()[0])


def build_batch_select_sql(
    cfg: config.TableRedactionConfig,
    where: "str | None",
    full_refresh: bool,
    num_batches: int,
    bucket: int,
) -> str:
    """SELECT PK + redacted columns for one hash-bucket batch.

    Collapses a repeated primary key to one row (see ``_dedupe_qualify``) and
    carries two per-row markers: how many rows shared that key
    (``SOURCE_KEY_COPIES_COLUMN``, logged and stripped before redaction) and
    the identity of the row kept (``SOURCE_ROW_HASH_COLUMN``, staged, and what
    the MERGE joins on). So a non-unique source costs one redaction rather than
    several, is reported rather than silently absorbed, and the row the MERGE
    completes is provably the row that was redacted.
    """
    cols = ", ".join(_select_items(cfg))
    copies = (
        f"COUNT(*) OVER (PARTITION BY {_key_expressions(cfg)}) "
        f"AS {_q(SOURCE_KEY_COPIES_COLUMN)}"
    )
    filt = _row_filter(cfg, where, full_refresh, num_batches, bucket)
    sql = (
        f"SELECT {cols}, {copies}, {_ROW_HASH_ITEM} "
        f"FROM {cfg.source_table} s"
    )
    if filt:
        sql += f" WHERE {filt}"
    return f"{sql} {_dedupe_qualify(cfg)}"


def build_staging_ddl(cfg: config.TableRedactionConfig, staging: str) -> str:
    """DDL for a transient staging table of PK + redacted columns only.

    VARIANT columns are staged as VARCHAR so the redacted JSON text can be
    bulk-loaded via ``write_pandas`` (Parquet + COPY); the MERGE re-parses
    them with PARSE_JSON. This is the fast, millions-scale load path — no
    per-row INSERTs.

    Redacted SCALAR columns are cast to unbounded VARCHAR right here (the
    staging table is CTAS'd LIKE source, so they would otherwise inherit the
    source's declared width and overflow on a 64-char SHA-256 digest or a
    ``<PERSON>`` placeholder). Emitting them wide in the DDL removes the
    per-batch introspect + ALTER round-trips that widening after the fact cost.
    """
    variant = _variant_base_columns(cfg)
    scalar_redacted = set(_scalar_redacted_columns(cfg))

    derived = _derived_key_projections(cfg)

    def _project(column: str) -> str:
        if column in derived:
            return derived[column]
        if column in variant:
            return f"TO_VARCHAR({_q(column)}) AS {_q(column)}"
        if column in scalar_redacted:
            return f"CAST({_q(column)} AS VARCHAR) AS {_q(column)}"
        return f"{_q(column)}"

    cols = ", ".join(_project(c) for c in _select_columns(cfg))
    # Staging must preserve the source-row identity, or the MERGE can only
    # match on the key and may pair these redacted values with the columns of
    # a different row sharing that key.
    return (
        f"CREATE OR REPLACE TRANSIENT TABLE {staging} AS "
        f"SELECT {cols}, {_ROW_HASH_ITEM} "
        f"FROM {cfg.source_table} s WHERE 1 = 0"
    )


# Per-row marker the batch read carries out of Snowflake: how many source rows
# share this row's primary key. Stripped from the rows before they are redacted
# or staged (see pop_duplicate_key_marker), so it never reaches the MERGE.
SOURCE_KEY_COPIES_COLUMN: Final = "_SRC_KEY_COPIES"
# Identity of the source row a read redacted: HASH over ALL its columns. It is
# STAGED with the redacted values and the MERGE joins on it, so the row that
# supplies the remaining columns is provably the row that was redacted -- not
# merely one the MERGE picked by the same rule (the two sides can see different
# candidates: an ad-hoc ``where`` scopes only the read, and the source can
# change between the two statements). Snowflake allows ``*`` as a function
# argument only in a SELECT clause, hence the projected alias.
SOURCE_ROW_HASH_COLUMN: Final = "_SRC_ROW_HASH"
# Both builders alias the source table ``s``, so one expression serves both.
_ROW_HASH_ITEM: Final = f'HASH(s.*) AS "{SOURCE_ROW_HASH_COLUMN}"'


def _dedupe_qualify(cfg: config.TableRedactionConfig) -> str:
    """QUALIFY keeping ONE source row per primary key, newest first.

    Used by the batch READ, so a key the source repeats is redacted and staged
    exactly once instead of fanning out through the MERGE. ``ROW_NUMBER``
    requires an ORDER BY; the row hash breaks a tie on the recency column
    deterministically and covers every column, so a config with neither a
    watermark nor a delta column still resolves to a single row.
    """
    partition = _key_expressions(cfg)
    recency = cfg.watermark_column or cfg.delta_column
    order = _q(SOURCE_ROW_HASH_COLUMN)
    if recency:
        order = f"{_q(recency)} DESC NULLS LAST, {order}"
    return (
        "QUALIFY ROW_NUMBER() OVER ("
        f"PARTITION BY {partition} ORDER BY {order}) = 1"
    )


def _collapse_identical_qualify(cfg: config.TableRedactionConfig) -> str:
    """QUALIFY collapsing BYTE-IDENTICAL copies of a staged row's source row.

    Runs on the JOINED result, not on the source. The join is on key AND row
    identity, so the only rows it can duplicate are byte-identical copies —
    they share the identity and both match the one staged row. Collapsing them
    afterwards keeps the window over the handful of joined rows; putting it on
    the source subquery instead would window the WHOLE table, which a recurring
    run cannot even prune (it passes no MERGE predicate, because its watermark
    column is mutable) and which every batch would then repeat.
    """
    partition = _key_expressions(cfg, "src")
    row_hash = f"src.{_q(SOURCE_ROW_HASH_COLUMN)}"
    return (
        "QUALIFY ROW_NUMBER() OVER ("
        f"PARTITION BY {partition}, {row_hash} ORDER BY {row_hash}) = 1"
    )


def _merge_using_clause(
    cfg: config.TableRedactionConfig,
    all_columns: list[str],
    staging: str,
    where: "str | None",
) -> str:
    """USING subquery: redacted cols projected from staging, rest from source.

    The stable business ``where`` (immutable per row — a date window / explicit
    predicate) is pushed onto the source side so Snowflake prunes source
    micro-partitions instead of re-scanning the whole table on every batch;
    because the window is immutable per row, it cannot drop a staged row.

    The join matches on the primary key AND the identity of the row the read
    actually redacted (``SOURCE_ROW_HASH_COLUMN``, staged alongside the
    redacted values). Matching on the key alone would let this subquery pick a
    different row than the read did — an ad-hoc ``where`` scopes only the read,
    and the source can change between the two statements — and the MERGE would
    then write the redacted values of one row beside the remaining columns of
    another: a row that never existed. With the identity in the join, a source
    row that changed in between simply fails to match, so the staged row is
    skipped and the next window redacts the new version.

    That leaves byte-identical copies, which share an identity and so both
    match the one staged row; the trailing QUALIFY collapses them. Without it
    the fan-out would return, and Snowflake resolves fan-out differently on the
    two MERGE branches: an already-present target row raises "Duplicate row
    detected during DML action" and kills the batch, while an absent one
    silently INSERTs every fanned-out row — a corrupted target rather than a
    failure.
    """
    redacted = set(_redacted_top_columns(cfg))
    variant = _variant_base_columns(cfg)

    def _project(column: str) -> str:
        if column in variant:
            # staged as VARCHAR JSON text -> back to VARIANT
            return f"PARSE_JSON(r.{_q(column)}) AS {_q(column)}"
        if column in redacted:
            return f"r.{_q(column)} AS {_q(column)}"
        return f"src.{_q(column)} AS {_q(column)}"

    # A key held inside a VARIANT is not one of the copied columns, so it is
    # carried through from staging for the MERGE's ON clause.
    projection = ", ".join(
        [_project(c) for c in all_columns]
        + [f"r.{_q(a)} AS {_q(a)}" for a in _derived_key_projections(cfg)]
    )
    identity = _q(SOURCE_ROW_HASH_COLUMN)
    join_on = " AND ".join(
        [
            f"{key_expression(k, 'src')} = r.{_q(config.key_alias(k))}"
            for k in cfg.primary_key
        ]
        + [f"src.{identity} = r.{identity}"]
    )
    window = f" WHERE ({where})" if where else ""
    source = (
        f"(SELECT s.*, {_ROW_HASH_ITEM} FROM {cfg.source_table} s{window}) src"
    )
    return (
        f"SELECT {projection} FROM {staging} r "
        f"JOIN {source} ON {join_on} "
        f"{_collapse_identical_qualify(cfg)}"
    )


def _merge_upsert_clause(
    cfg: config.TableRedactionConfig, all_columns: list[str]
) -> str:
    """WHEN MATCHED/NOT MATCHED tail of the MERGE.

    AUDIT_COLUMN is set to write-time here (not projected from v / source), so
    every inserted OR updated redacted row records when THIS pipeline wrote it.
    """
    non_key = [c for c in all_columns if c not in cfg.primary_key]
    update_sets = [f"t.{_q(c)} = v.{_q(c)}" for c in non_key]
    update_sets.append(f"t.{_q(AUDIT_COLUMN)} = CURRENT_TIMESTAMP()")
    updates = ", ".join(update_sets)
    insert_cols = ", ".join(f"{_q(c)}" for c in [*all_columns, AUDIT_COLUMN])
    insert_vals = ", ".join(
        [*(f"v.{_q(c)}" for c in all_columns), "CURRENT_TIMESTAMP()"]
    )
    return (
        f"WHEN MATCHED THEN UPDATE SET {updates} "
        f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
        f"VALUES ({insert_vals})"
    )


def build_batch_merge_sql(
    cfg: config.TableRedactionConfig,
    all_columns: list[str],
    staging: str,
    where: "str | None",
) -> str:
    """MERGE upserting one batch: redacted cols from staging, rest from source.

    Staging already holds exactly this batch's rows, so the staging INNER JOIN
    scopes the MERGE to those exact primary keys — the resume anti-join and the
    hash-bucket MOD slice are deliberately NOT re-applied here (they would be
    redundant, and re-checking the anti-join against a target this MERGE is
    itself writing is TOCTOU-unsafe).
    """
    merge_on = " AND ".join(
        f"{key_expression(k, 't')} = v.{_q(config.key_alias(k))}"
        for k in cfg.primary_key
    )
    using = _merge_using_clause(cfg, all_columns, staging, where)
    return (
        f"MERGE INTO {cfg.target_table} t USING ({using}) v ON {merge_on} "
        f"{_merge_upsert_clause(cfg, all_columns)}"
    )


def _staging_frame(
    rows: list[dict[str, Any]],
    columns: list[str],
    variant: set[str],
) -> "pd.DataFrame":
    """DataFrame for bulk load: VARIANT columns serialized to JSON text.

    A VARIANT that is SQL NULL stays None (-> NULL after write_pandas);
    otherwise it is losslessly serialized so the MERGE's PARSE_JSON rebuilds
    the original structure.
    """
    records = []
    for row in rows:
        record = {}
        for column in columns:
            value = row.get(column)
            if column in variant:
                record[column] = (
                    None if value is None else _variant_json.dumps(value)
                )
            else:
                record[column] = value
        records.append(record)
    return pd.DataFrame(records, columns=columns)


def read_batch(
    connection: Any, cfg: config.TableRedactionConfig, batch: ReadBatch
) -> list[dict[str, Any]]:
    """One batch's PK + redacted columns; VARIANT columns parsed to Python."""
    cursor = connection.cursor()
    cursor.execute(
        build_batch_select_sql(
            cfg,
            batch.where,
            batch.full_refresh,
            batch.num_batches,
            batch.bucket,
        )
    )
    column_names = [c[0] for c in cursor.description]
    variant_columns = _variant_base_columns(cfg)
    rows: list[dict[str, Any]] = []
    for record in cursor.fetchall():
        row = dict(zip(column_names, record))
        for name in variant_columns:
            value = row.get(name)
            if isinstance(value, str) and value:
                try:
                    row[name] = _variant_json.loads(value)
                except (ValueError, TypeError):
                    # Non-JSON string in a VARIANT column: leave as-is
                    # rather than failing the whole batch (parity with the
                    # original per-field JSONDecodeError fallback).
                    pass
        rows.append(row)
    return rows


def write_batch(
    connection: Any,
    cfg: config.TableRedactionConfig,
    batch: WriteBatch,
    logger: Any,
) -> int:
    """Stages this batch's redacted rows and MERGE them into the target."""
    if not batch.rows:
        logger.info(
            "Batch %s/%s empty for %s",
            batch.bucket,
            batch.num_batches,
            cfg.table_key,
        )
        return 0
    staging_columns = list(batch.rows[0].keys())
    variant = _variant_base_columns(cfg)
    staging = f"{cfg.target_table}__STG_{uuid.uuid4().hex[:8].upper()}"
    frame = _staging_frame(batch.rows, staging_columns, variant)
    cursor = connection.cursor()
    try:
        # Staging DDL already emits redacted scalar columns as unbounded
        # VARCHAR (see build_staging_ddl), so no per-batch widen is needed.
        cursor.execute(build_staging_ddl(cfg, staging))
        # Bulk-load via Parquet + server-side COPY (no per-row INSERTs).
        _bulkload.write_frame(connection, frame, staging)
        cursor.execute(
            build_batch_merge_sql(cfg, batch.all_columns, staging, batch.where)
        )
        # Actual rows the MERGE inserted+updated, captured BEFORE the
        # finally-block DROP overwrites cursor.rowcount. More accurate than
        # len(rows), which over-counts when the source-side window prunes a
        # staged row (TOCTOU); falls back to len(rows) when the driver does
        # not report a usable count.
        merged_rowcount = cursor.rowcount
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {staging}")
    merged = (
        merged_rowcount
        if isinstance(merged_rowcount, int) and merged_rowcount >= 0
        else len(batch.rows)
    )
    logger.info(
        "Merged %s rows into %s (batch %s/%s)",
        merged,
        cfg.target_table,
        batch.bucket,
        batch.num_batches,
    )
    if merged < len(batch.rows):
        # A staged row reaches the target only while its source row still
        # matches: the MERGE prunes on the immutable window and joins on the
        # row identity, so a row rewritten upstream between the read and this
        # statement drops out. Harmless — the next window redacts the new
        # version — but never silent, or a shrinking batch looks like success.
        logger.warning(
            "%s: batch %s/%s staged %s row(s) but merged %s; the rest were "
            "rewritten upstream mid-batch and are redacted again by the next "
            "run whose window covers them.",
            cfg.table_key,
            batch.bucket,
            batch.num_batches,
            len(batch.rows),
            merged,
        )
    return merged
