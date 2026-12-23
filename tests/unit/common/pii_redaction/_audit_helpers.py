"""Shared assertions for the mandatory ``_LOADED_AT`` audit column."""

from __future__ import annotations

from typing import Any


def assert_audit_not_null_sequence(cursor: Any) -> None:
    """Assert the executed SQL enforces NOT NULL on ``_LOADED_AT`` correctly.

    The column is ADD-ed nullable (Snowflake forbids a non-constant DEFAULT /
    NOT NULL against existing rows), so the constraint must be reached by:
    add nullable -> stamp any NULLs -> ``ALTER COLUMN ... SET NOT NULL``, in
    that order (cannot SET NOT NULL while NULLs remain).
    """
    calls = [c.args[0] for c in cursor.execute.call_args_list]
    add_idx = next(
        i
        for i, c in enumerate(calls)
        if 'ADD COLUMN IF NOT EXISTS "_LOADED_AT"' in c
    )
    backfill_idx = next(
        i
        for i, c in enumerate(calls)
        if 'SET "_LOADED_AT" = CURRENT_TIMESTAMP()' in c
        and 'WHERE "_LOADED_AT" IS NULL' in c
    )
    setnn_idx = next(
        i
        for i, c in enumerate(calls)
        if 'ALTER COLUMN "_LOADED_AT" SET NOT NULL' in c
    )
    assert add_idx < backfill_idx < setnn_idx
