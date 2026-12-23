"""Structural tests for the Circana S3 SQL scripts."""

import pathlib
import string
from typing import Final

import pytest

_SQL_DIR: Final = (
    pathlib.Path(__file__).resolve().parents[3] / "sharkninja/circana_s3/sql"
)


def _read(stem: str) -> str:
    """A script's text, lower-cased."""
    return (_SQL_DIR / f"{stem}.sql").read_text(encoding="utf-8").lower()


@pytest.mark.parametrize(
    "path", sorted(_SQL_DIR.glob("*.sql")), ids=lambda p: p.stem
)
def test_scripts_never_name_a_database(path: pathlib.Path) -> None:
    """No script names a database; the connection supplies it."""
    text = path.read_text(encoding="utf-8").lower()
    assert "sn_dev_" not in text
    assert "data_lake" not in text
    assert "use database" not in text


@pytest.mark.parametrize(
    "path", sorted(_SQL_DIR.glob("*.sql")), ids=lambda p: p.stem
)
def test_scripts_are_valid_format_strings(path: pathlib.Path) -> None:
    """Every placeholder parses, so ``format_map`` cannot fail at run time."""
    fields = [
        field
        for _, field, _, _ in string.Formatter().parse(path.read_text())
        if field is not None
    ]
    assert all(field.isidentifier() for field in fields)


def test_create_statements_are_idempotent() -> None:
    """Every CREATE uses IF NOT EXISTS and never replaces a table."""
    for stem in ("create_history_table", "create_table_from_staging"):
        text = _read(stem)
        assert "create table if not exists" in text
        assert "create or replace" not in text


def test_history_table_has_loaded_at() -> None:
    """The history table carries a non-null ``_loaded_at`` timestamp."""
    assert "_loaded_at timestamp_tz not null" in _read("create_history_table")


def test_landing_table_loaded_at_is_not_null_timestamp_tz() -> None:
    """A new landing table gets ``_LOADED_AT`` as a non-null TIMESTAMP_TZ."""
    text = _read("create_table_from_staging")
    assert "as timestamp_tz" in text
    assert "modify column {loaded_at_column} set not null" in text


def test_load_file_is_one_transaction() -> None:
    """Delete, insert and history update commit together, in that order."""
    text = _read("load_file")
    positions = [
        text.index(token)
        for token in (
            "begin transaction",
            "delete from {table_name}",
            "insert into {table_name}",
            "merge into {history_table}",
            "commit",
        )
    ]
    assert positions == sorted(positions)


def test_load_file_deletes_only_its_own_file() -> None:
    """The delete is scoped to the file being loaded by its full S3 URI, so
    other deliveries, including same-named files under another prefix, stay
    in the landing table.
    """
    text = _read("load_file")
    assert "where {raw_filename_column} = '{raw_filename}'" in text
    assert "{file_source_column}" not in text
    assert "truncate" not in text
