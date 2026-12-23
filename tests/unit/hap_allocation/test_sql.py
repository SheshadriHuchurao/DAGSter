"""Structural tests for the HAP allocation SQL scripts.

``test_pipeline.py`` tests that each placeholder gets a value.
"""

import pathlib
from typing import Final

import pytest

from sharkninja.hap_allocation import _constants

_SCRIPTS: Final = {
    path.stem: path.read_text(encoding="utf-8").lower()
    for path in (
        pathlib.Path(__file__).resolve().parents[3]
        / "sharkninja/hap_allocation/sql"
    ).glob("*.sql")
}


def _statements(stem: str) -> str:
    """A script's text without its comment lines."""
    return "\n".join(
        line
        for line in _SCRIPTS[stem].splitlines()
        if not line.lstrip().startswith("--")
    )


def test_no_script_names_a_database() -> None:
    """The connection supplies the database, so no script names one."""
    for stem, text in _SCRIPTS.items():
        for token in ("sn_dev_", "data_lake", "use database"):
            assert token not in text, f"{stem} contains {token}"


@pytest.mark.parametrize("stem", ["create_table", "create_history_table"])
def test_tables_are_created_idempotently_with_loaded_at(stem: str) -> None:
    """Each CREATE keeps an existing table and adds a ``_loaded_at``."""
    text = _statements(stem)
    assert text.count("create table if not exists") == 1
    assert "create or replace" not in text
    assert "_loaded_at timestamp_tz not null" in text


def test_load_file_opens_the_transaction_the_client_commits() -> None:
    """The append runs in a transaction the script leaves open, so the
    client can record the file in it before the commit.
    """
    text = _statements("load_file")
    assert text.index("begin transaction") < text.index(
        "insert into {table_name}"
    )
    assert "commit" not in text
    assert "{history_table}" not in text


def test_load_file_only_appends() -> None:
    """The load only appends rows. Downstream keeps the latest row per key."""
    text = _statements("load_file")
    for statement in ("merge into", "update ", "delete from"):
        assert statement not in text


def test_every_staged_column_is_appended() -> None:
    """The load appends the source and update times to order repeated keys."""
    text = _statements("load_file")
    for column in (
        *_constants.KEY_COLUMNS,
        _constants.QUANTITY_COLUMN,
        _constants.LAST_UPDATED_COLUMN,
        _constants.SOURCE_FILE_AT_COLUMN,
    ):
        assert column in text
