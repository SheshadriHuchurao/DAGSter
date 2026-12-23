"""Structural tests for the TrackIT SQL scripts.

These guard the load contract without a live Snowflake: every typed column in
``create_table.sql`` must be populated by a name-bound assignment in
``load_staging.sql``. Because the assignments are ``col = _RAW:"<key>"``
pairs (not a positional ``SELECT`` projection), a SQL formatter that reorders
statements cannot silently break the mapping.
"""

from __future__ import annotations

import pathlib
import re
from typing import Final

_SQL_DIR: Final = (
    pathlib.Path(__file__).resolve().parents[3] / "sharkninja/trackit/sql"
)
_SYSTEM_COLUMNS: Final = {"_raw", "_loaded_at"}


def _table_columns(create_stmt_regex: str) -> list[str]:
    """All column names (including system) declared by a CREATE statement."""
    text = (_SQL_DIR / "create_table.sql").read_text(encoding="utf-8")
    body = re.search(create_stmt_regex, text, re.S | re.I)
    assert body is not None
    columns = []
    for line in body.group(1).splitlines():
        match = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*)\s+[A-Z]", line)
        if match:
            columns.append(match.group(1).lower())
    return columns


def _create_columns() -> list[str]:
    """The typed column names declared for the main table (excluding system)."""
    return [
        c
        for c in _table_columns(r"create table[^(]*\((.*?)\);")
        if c not in _SYSTEM_COLUMNS
    ]


def _update_assignments() -> dict[str, str]:
    """Maps each UPDATE-assigned column to the JSON key it reads from _RAW."""
    text = (_SQL_DIR / "load_staging.sql").read_text(encoding="utf-8")
    update = re.search(r"update .*? set(.*?);", text, re.S | re.I)
    assert update is not None
    pairs = re.findall(
        r'([a-z_]+)\s*=\s*[^,;]*?_raw:"([A-Za-z0-9]+)"', update.group(1)
    )
    return dict(pairs)


def test_every_typed_column_is_loaded() -> None:
    """Each typed table column has a matching UPDATE assignment."""
    columns = _create_columns()
    assignments = _update_assignments()
    assert columns, "no typed columns parsed from create_table.sql"
    missing = [col for col in columns if col not in assignments]
    assert not missing, f"typed columns never loaded: {missing}"


def test_load_is_name_bound_snake_to_camel() -> None:
    """Each snake_case column reads its own camelCase JSON key from _RAW."""

    def to_camel(snake: str) -> str:
        head, *rest = snake.split("_")
        return head + "".join(part.title() for part in rest)

    assignments = _update_assignments()
    for column, expected_key in {
        "carrier_name": "carrierName",
        "destination_arrival_time": "destinationArrivalTime",
        "cc_sn_shp_to_loc": "ccSnShpToLoc",
    }.items():
        assert assignments[column] == expected_key
    mismatches = {
        col: key
        for col, key in assignments.items()
        if key.lower() != to_camel(col).lower()
    }
    assert not mismatches, f"snake<->camel key mismatches: {mismatches}"


def test_staging_load_pins_todays_file() -> None:
    """Staging load targets the staging table and exactly one pinned file."""
    text = (_SQL_DIR / "load_staging.sql").read_text(encoding="utf-8").lower()
    assert "truncate table if exists {staging_table}" in text
    assert "copy into {staging_table}" in text
    assert "files = ('{file_path}')" in text  # only today's file
    assert "force = true" in text  # always reload after truncate
    assert "strip_outer_array = true" in text
    assert "on_error = 'abort_statement'" in text  # bad file aborts, no swap
    # the staging load must NOT touch the live table
    assert "{table_name}" not in text
    # exactly one of each statement (guards against generator duplication)
    assert text.count("truncate table") == 1
    assert text.count("copy into") == 1
    assert text.count("update {staging_table} set") == 1


def test_swap_is_a_single_atomic_overwrite() -> None:
    """The swap replaces the live table in one INSERT OVERWRITE from staging."""
    text = (
        (_SQL_DIR / "swap_into_table.sql").read_text(encoding="utf-8").lower()
    )
    assert "insert overwrite into {table_name}" in text
    assert "select * from {staging_table}" in text


def test_main_and_staging_have_identical_columns() -> None:
    """``INSERT OVERWRITE ... SELECT *`` is safe only if the main and staging
    tables declare the same columns in the same order.
    """
    main = _table_columns(r"create table[^(]*\((.*?)\);")
    staging = _table_columns(r"create transient table[^(]*\((.*?)\);")
    assert (
        main == staging and len(main) == 109
    )  # 107 typed + _raw + _loaded_at


def test_timestamps_tolerate_multiple_formats() -> None:
    """Timestamp casts fall back across ms / second / date-only formats."""
    text = (_SQL_DIR / "load_staging.sql").read_text(encoding="utf-8")
    assert "'YYYYMMDDHH24MISS.FF3'" in text
    assert "'YYYYMMDDHH24MISS'" in text
    assert "'YYYYMMDD'" in text


def test_create_table_is_idempotent() -> None:
    """DDL uses CREATE ... IF NOT EXISTS (never CREATE OR REPLACE)."""
    text = (_SQL_DIR / "create_table.sql").read_text(encoding="utf-8").lower()
    assert "create table if not exists {table_name}" in text
    assert "create transient table if not exists {staging_table}" in text
    assert "create or replace" not in text
    assert "_loaded_at timestamp_tz not null" in text
