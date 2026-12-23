"""Unit tests for the TEEXMA Snowflake helper and SQL scripts."""

# pylint: disable=protected-access

import pathlib
from unittest import mock

import pytest

from sharkninja.teexma import _constants, _snowflake

_COUNTS = {data_set: 2 for data_set in _constants.DATA_SETS}


def test_sql_scripts_are_idempotent_and_audited() -> None:
    """The DDL uses IF NOT EXISTS. It has the ``_loaded_at`` column.

    COPY has no CREDENTIALS clause. The named stage holds the credentials.
    """
    sql_dir = pathlib.Path(_snowflake.__file__).parent / "sql"
    create = (sql_dir / "create_table.sql").read_text(encoding="utf-8")
    copy = (sql_dir / "copy_into_table.sql").read_text(encoding="utf-8")
    assert "CREATE TABLE IF NOT EXISTS" in create
    assert "_loaded_at TIMESTAMP_TZ NOT NULL" in create
    assert "CREDENTIALS" not in copy and "ABORT_STATEMENT" in copy
    assert "DELETE" not in copy
    assert not (sql_dir / "commit_transaction.sql").exists()


@pytest.mark.parametrize(
    ("responses", "expected"),
    [
        (
            [
                ("Statement executed successfully.",),
                (5,),
                ("teexma/objects/run/part_0000.json.gz", "LOADED", 3, 3),
                ("s3://b/k2", "LOADED", 4, 4),
            ],
            7,
        ),
        ([{"file": "k", "rows_loaded": 2}], 2),
        ([{"FILE": "k", "ROWS_LOADED": 5}], 5),
        (
            [
                (
                    "part_0000.json.gz",
                    "Loaded",
                    6,
                    6,
                    1,
                    0,
                    None,
                    None,
                    None,
                    None,
                )
            ],
            6,
        ),
        ([("Copy executed with 0 files processed.",)], 0),
    ],
)
def test_rows_loaded_sums_copy_results(responses: list, expected: int) -> None:
    """Only COPY result rows count toward the loaded total."""
    assert _snowflake.rows_loaded(responses) == expected


class TestLoadSnapshot:
    """The load commits only when every table has its expected rows."""

    def test_commits_when_counts_match(self) -> None:
        """The load truncates and copies every table, then commits once."""
        client, connection, calls = self._client(2)
        loaded = client.load_snapshot("run", _COUNTS)
        assert loaded == _COUNTS
        assert calls[0] == "begin_transaction"
        assert calls.count("truncate_table") == len(_constants.DATA_SETS)
        assert calls.count("copy_into_table") == len(_constants.DATA_SETS)
        connection.commit.assert_called_once()
        connection.rollback.assert_not_called()

    def test_rolls_back_when_counts_differ(self) -> None:
        """A count mismatch rolls back every table."""
        client, connection, _ = self._client(1)
        with pytest.raises(_snowflake.LoadError):
            client.load_snapshot("run", _COUNTS)
        connection.rollback.assert_called_once()
        connection.commit.assert_not_called()

    def test_failed_rollback_keeps_the_first_error(self) -> None:
        """A lost connection during rollback does not hide the load error."""
        client, connection, _ = self._client(1)
        connection.rollback.side_effect = _snowflake.snowflake_errors.Error()
        with pytest.raises(_snowflake.LoadError):
            client.load_snapshot("run", _COUNTS)

    def _client(
        self, rows_per_table: int
    ) -> tuple[_snowflake.Client, mock.MagicMock, list[str]]:
        connection = mock.MagicMock()
        client = _snowflake.Client(mock.MagicMock(), connection)
        copy_row = ("f.json.gz", "LOADED", rows_per_table, rows_per_table)
        calls: list[str] = []

        def execute(file_stem: str, mapping: dict | None = None) -> list:
            del mapping
            calls.append(file_stem)
            return [copy_row] if file_stem == "copy_into_table" else []

        client.execute_domain_script = execute  # type: ignore[assignment]
        client._execute_common_script = execute  # type: ignore[assignment]
        return client, connection, calls


# Tokens from the AGENTS.md rule "Snowflake Object Names Must Not Contain Test
# or Placeholder Words". Matching is case-insensitive and on substrings.
_PLACEHOLDER_TOKENS = (
    "test",
    "data_lake_test",
    "tmp",
    "temp",
    "dummy",
    "sample",
    "scratch",
    "staging_test",
    "foo",
    "bar",
    "baz",
    "todo",
    "xxx",
    "delete_me",
    "do_not_use",
    "_old",
    "_new",
    "_copy",
    "_bak",
    "_v2",
    "sn_dev_",
)


def _snowflake_object_names() -> list[str]:
    names = [_constants.SCHEMA_NAME, _constants.GROUP_NAME]
    for data_set in _constants.DATA_SETS:
        names.append(_constants.table_name(data_set))
        names.append(_constants.stage_name(data_set))
    return names


@pytest.mark.parametrize("name", _snowflake_object_names())
def test_snowflake_object_names_have_no_placeholder_tokens(name: str) -> None:
    """No schema, table, stage, or group name has a placeholder token."""
    lowered = name.lower()
    found = [token for token in _PLACEHOLDER_TOKENS if token in lowered]
    assert not found, f"{name} contains {found}"


def test_sql_files_have_no_placeholder_tokens() -> None:
    """No identifier in the module SQL has a placeholder token.

    Template placeholders in sqlfluff context lines are not identifiers.
    """
    sql_dir = pathlib.Path(_snowflake.__file__).parent / "sql"
    for sql_file in sql_dir.glob("*.sql"):
        lines = [
            line
            for line in sql_file.read_text(encoding="utf-8")
            .lower()
            .splitlines()
            if not line.startswith("-- sqlfluff:")
        ]
        text = "\n".join(lines)
        found = [token for token in _PLACEHOLDER_TOKENS if token in text]
        assert not found, f"{sql_file.name} contains {found}"
