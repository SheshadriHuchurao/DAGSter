"""Per-source watermark control table for the recurring redaction.

Replaces the Dagster-partition-as-watermark model: each source's last
successfully-processed instant is stored in a Snowflake control table, and the
daily run reads it to size that source's window ``[watermark - lookback, high]``
where ``high = MAX(CONVERT_TIMEZONE('UTC', watermark_col))`` at plan time. The
watermark is advanced (per source) ONLY after that source's batches succeed.

TIMEZONE: everything is UTC. The watermark column is ``TIMESTAMP_TZ`` and always
written as a UTC-normalized value (``CONVERT_TIMEZONE('UTC', ...)`` /
offset-bearing literals), so a session default of ``America/Los_Angeles`` — or
an ``LTZ`` source column (SF ``SYSTEMMODSTAMP__C``) rendering in session time —
can never drift the window. Callers additionally ``set_session_utc`` on every
connection (see ``snowflake_io``).

All Snowflake access goes through injected DB-API ``connection`` objects so the
orchestration is unit-testable without a live warehouse.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

from sharkninja.common import utils
from sharkninja.common.pii_redaction import _settings, config

_q = utils.quote_snowflake_identifier


# The watermark control table lives IN EACH SOURCE'S REDACTED SCHEMA (not one
# shared schema): `{DB}.{schema-of-target}.REDACTION_WATERMARK`, keyed by
# TABLE_KEY (a schema can hold >1 source, e.g. SALESFORCE_REDACTED). Deriving
# the location from the target keeps each redacted schema self-contained.
_WATERMARK_TABLE_NAME = "REDACTION_WATERMARK"


def watermark_table(cfg: config.TableRedactionConfig) -> str:
    """Fully-qualified watermark table in this source's redacted schema."""
    return _settings.control_table(cfg.target_table, _WATERMARK_TABLE_NAME)


def build_watermark_ddl(cfg: config.TableRedactionConfig) -> str:
    """CREATE TABLE IF NOT EXISTS DDL for this source's watermark table.

    ``WATERMARK_TS`` is ``TIMESTAMP_TZ`` (offset-bearing) so the stored instant
    is unambiguous regardless of the session timezone.
    """
    return (
        f"CREATE TABLE IF NOT EXISTS {watermark_table(cfg)} ("
        "TABLE_KEY VARCHAR PRIMARY KEY, "
        "WATERMARK_TS TIMESTAMP_TZ, "
        "UPDATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(), "
        '"_LOADED_AT" TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP() NOT NULL)'
    )


def ensure_watermark_table(
    connection: Any, cfg: config.TableRedactionConfig
) -> None:
    """Creates the redacted schema (if needed) and the watermark table if absent."""
    table = watermark_table(cfg)
    schema = table.rsplit(".", 1)[0]
    cursor = connection.cursor()
    cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    cursor.execute(build_watermark_ddl(cfg))
    # Mandatory load-audit column (AGENTS.md); enforce NOT NULL. Snowflake
    # forbids a non-constant DEFAULT / NOT NULL on ALTER ... ADD COLUMN against
    # existing rows (42601), so on a pre-existing table land it nullable, stamp
    # any NULLs, THEN set the constraint; a freshly-created table already has it
    # NOT NULL from the CREATE DDL, so the backfill is a no-op there.
    cursor.execute(
        f'ALTER TABLE {table} ADD COLUMN IF NOT EXISTS "_LOADED_AT" '
        "TIMESTAMP_TZ"
    )
    cursor.execute(
        f'UPDATE {table} SET "_LOADED_AT" = CURRENT_TIMESTAMP() '
        'WHERE "_LOADED_AT" IS NULL'
    )
    cursor.execute(
        f'ALTER TABLE {table} ALTER COLUMN "_LOADED_AT" SET NOT NULL'
    )


def read_watermark(
    connection: Any, cfg: config.TableRedactionConfig
) -> "dt.datetime | None":
    """Last successfully-processed UTC instant for ``cfg`` (or None).

    Reads THIS source's row (``TABLE_KEY = cfg.table_key``) from the watermark
    table in its redacted schema. A ``TIMESTAMP_TZ`` column comes back tz-aware.
    """
    cursor = connection.cursor()
    cursor.execute(
        f"SELECT WATERMARK_TS FROM {watermark_table(cfg)} "
        f"WHERE TABLE_KEY = '{cfg.table_key}'"
    )
    row = cursor.fetchone()
    return row[0] if row else None


def high_water(
    connection: Any, cfg: config.TableRedactionConfig, low: str
) -> "dt.datetime | None":
    """MAX(watermark_col) at/after ``low``, normalized to UTC (or None if 0 rows).

    This is the instant the run will advance the watermark to on success: the
    newest row that EXISTS now within the window. ``low`` is a validated
    UTC-offset ISO literal. Advancing to a value that is actually present (vs a
    wall clock) means "we covered up to here" is literally true; rows arriving
    later have a larger watermark and are caught by the next run.
    """
    if not cfg.watermark_column:
        raise ValueError(
            f"{cfg.table_key} has no watermark_column; not recurring-eligible"
        )
    col = f"{_q(cfg.watermark_column)}"
    sql = (
        f"SELECT MAX(CONVERT_TIMEZONE('UTC', {col})) "
        f"FROM {cfg.source_table} WHERE {col} >= '{low}'"
    )
    if cfg.default_where:
        # default_where is validated once at config import (config.py, after
        # _validate_where is defined), so raw interpolation here is safe.
        sql += f" AND ({cfg.default_where})"
    cursor = connection.cursor()
    cursor.execute(sql)
    row = cursor.fetchone()
    value = row[0] if row else None
    # CONVERT_TIMEZONE('UTC', ...) yields a NAIVE (NTZ) UTC wall-clock; attach
    # UTC so callers get a tz-aware instant and emit an explicit-offset literal.
    if value is not None and value.tzinfo is None:
        value = value.replace(tzinfo=dt.timezone.utc)
    return value


def advance_watermark(
    connection: Any,
    cfg: config.TableRedactionConfig,
    watermark_ts: dt.datetime,
) -> None:
    """Upserts ``cfg.table_key`` -> ``watermark_ts`` (UTC) in its watermark table.

    Called ONLY after the source's batches succeed. ``watermark_ts`` is a
    datetime we produced (from ``high_water``); it is emitted as an
    offset-bearing ISO literal and parsed with ``TO_TIMESTAMP_TZ`` so the stored
    instant is exact.
    """
    ts_iso = watermark_ts.isoformat()
    cursor = connection.cursor()
    # Monotonic (max-guarded) advance: only move the watermark FORWARD. The
    # MATCHED branch updates just when the new instant is greater, so two
    # overlapping runs (an overrunning hourly run racing the next tick) can
    # never regress the watermark to a lower value and force a needless re-scan
    # — correctness holds even if no instance-level concurrency limit is set.
    cursor.execute(
        f"MERGE INTO {watermark_table(cfg)} t USING ("
        f"SELECT '{cfg.table_key}' AS TABLE_KEY, "
        f"TO_TIMESTAMP_TZ('{ts_iso}') AS WATERMARK_TS) s "
        "ON t.TABLE_KEY = s.TABLE_KEY "
        "WHEN MATCHED AND s.WATERMARK_TS > t.WATERMARK_TS THEN UPDATE SET "
        "t.WATERMARK_TS = s.WATERMARK_TS, t.UPDATED_AT = CURRENT_TIMESTAMP(), "
        't."_LOADED_AT" = CURRENT_TIMESTAMP() '
        'WHEN NOT MATCHED THEN INSERT (TABLE_KEY, WATERMARK_TS, "_LOADED_AT") '
        "VALUES (s.TABLE_KEY, s.WATERMARK_TS, CURRENT_TIMESTAMP())"
    )
