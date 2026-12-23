"""Shared helpers for LightSource hash-state persistence."""

from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


@dataclass(frozen=True)
class HashStateUpsertSpec:
    """Configuration for a hash-state bulk upsert run."""

    state_table: str
    stage_table_prefix: str
    log_label: str
    chunk_size: int = 5000


def ensure_hash_state_table(connection: Any, state_table: str) -> None:
    """Create a persistent hash-state table when it does not already exist."""
    ddl = f"""
    CREATE TABLE IF NOT EXISTS {state_table} (
        record_key VARCHAR,
        payload_hash VARCHAR,
        last_run_id VARCHAR,
        updated_ts_utc TIMESTAMP_TZ,
        _loaded_at TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP()
    )
    """
    cursor = connection.cursor()
    try:
        cursor.execute(ddl)
    finally:
        cursor.close()


def fetch_hashes(
    connection: Any,
    state_table: str,
    record_keys: list[str],
) -> dict[str, str]:
    """Load existing payload hashes for the provided record keys."""
    if not record_keys:
        return {}

    existing_hashes: dict[str, str] = {}
    cursor = connection.cursor()
    try:
        chunk_size = 1000
        for index in range(0, len(record_keys), chunk_size):
            chunk = record_keys[index : index + chunk_size]
            placeholders = ", ".join(["%s"] * len(chunk))
            cursor.execute(
                (
                    "SELECT record_key, payload_hash "
                    f"FROM {state_table} "
                    f"WHERE record_key IN ({placeholders})"
                ),
                tuple(chunk),
            )
            for row in cursor.fetchall() or []:
                key = str(row[0]) if row and row[0] is not None else ""
                value = str(row[1]) if row and row[1] is not None else ""
                if key:
                    existing_hashes[key] = value
    finally:
        cursor.close()
    return existing_hashes


def _hash_state_stage_table_name(
    stage_table_prefix: str,
    run_id: str,
) -> str:
    """Internal helper for hash state stage table name."""
    run_token = re.sub(r"[^A-Za-z0-9_]", "_", run_id or "run")[:24]
    suffix = str(time.time_ns())[-10:]
    return f"{stage_table_prefix}_{run_token}_{suffix}"


def _hash_state_rows(
    record_hashes: dict[str, str],
    run_id: str,
) -> list[tuple[str, str, str, datetime]]:
    """Internal helper for hash state rows."""
    now_utc = datetime.now(timezone.utc)
    return [
        (record_key, payload_hash, run_id, now_utc)
        for record_key, payload_hash in record_hashes.items()
    ]


def _hash_state_create_stage_sql(stage_table: str) -> str:
    """Internal helper for hash state create stage sql."""
    return f"""
    CREATE TEMPORARY TABLE {stage_table} (
        record_key VARCHAR,
        payload_hash VARCHAR,
        last_run_id VARCHAR,
        updated_ts_utc TIMESTAMP_TZ
    )
    """


def _hash_state_insert_sql(stage_table: str) -> str:
    """Internal helper for hash state insert sql."""
    return f"""
    INSERT INTO {stage_table} (
        record_key,
        payload_hash,
        last_run_id,
        updated_ts_utc
    ) VALUES (%s, %s, %s, %s)
    """


def _hash_state_merge_sql(state_table: str, stage_table: str) -> str:
    """Internal helper for hash state merge sql."""
    return f"""
    MERGE INTO {state_table} t
    USING {stage_table} s
    ON t.record_key = s.record_key
    WHEN MATCHED THEN UPDATE SET
        payload_hash = s.payload_hash,
        last_run_id = s.last_run_id,
        updated_ts_utc = s.updated_ts_utc
    WHEN NOT MATCHED THEN INSERT (
        record_key, payload_hash, last_run_id, updated_ts_utc
    ) VALUES (
        s.record_key, s.payload_hash, s.last_run_id, s.updated_ts_utc
    )
    """


def upsert_hash_state_row_mode(
    *,
    connection: Any,
    state_table: str,
    record_hashes: dict[str, str],
    run_id: str,
) -> None:
    """Upsert record hashes with one MERGE per record."""

    if not record_hashes:
        return

    cursor = connection.cursor()
    merge_sql = f"""
    MERGE INTO {state_table} t
    USING (
        SELECT
            %s AS record_key,
            %s AS payload_hash,
            %s AS last_run_id,
            CURRENT_TIMESTAMP() AS updated_ts_utc
    ) s
    ON t.record_key = s.record_key
    WHEN MATCHED THEN UPDATE SET
        payload_hash = s.payload_hash,
        last_run_id = s.last_run_id,
        updated_ts_utc = s.updated_ts_utc
    WHEN NOT MATCHED THEN INSERT (
        record_key, payload_hash, last_run_id, updated_ts_utc
    ) VALUES (
        s.record_key, s.payload_hash, s.last_run_id, s.updated_ts_utc
    )
    """
    try:
        for record_key, payload_hash in record_hashes.items():
            cursor.execute(merge_sql, (record_key, payload_hash, run_id))
    finally:
        cursor.close()


def upsert_hash_state_bulk_mode(
    *,
    connection: Any,
    record_hashes: dict[str, str],
    run_id: str,
    spec: HashStateUpsertSpec,
) -> None:
    """Upsert record hashes with a temp stage table and one MERGE."""

    if not record_hashes:
        return

    logger = logging.getLogger(__name__)
    stage_table = _hash_state_stage_table_name(spec.stage_table_prefix, run_id)
    staged_rows = _hash_state_rows(record_hashes, run_id)
    create_stage_sql = _hash_state_create_stage_sql(stage_table)
    insert_stage_sql = _hash_state_insert_sql(stage_table)
    merge_sql = _hash_state_merge_sql(spec.state_table, stage_table)

    cursor = connection.cursor()
    try:
        cursor.execute(create_stage_sql)
        insert_started_at = time.perf_counter()
        for index in range(0, len(staged_rows), spec.chunk_size):
            cursor.executemany(
                insert_stage_sql,
                staged_rows[index : index + spec.chunk_size],
            )
        logger.info(
            (
                "%s hash state bulk stage insert completed | rows=%s "
                "chunk_size=%s duration=%.2fs"
            ),
            spec.log_label,
            len(staged_rows),
            spec.chunk_size,
            time.perf_counter() - insert_started_at,
        )

        merge_started_at = time.perf_counter()
        cursor.execute(merge_sql)
        logger.info(
            "%s hash state bulk merge completed | duration=%.2fs",
            spec.log_label,
            time.perf_counter() - merge_started_at,
        )
    finally:
        try:
            cursor.execute(f"DROP TABLE IF EXISTS {stage_table}")
        finally:
            cursor.close()
