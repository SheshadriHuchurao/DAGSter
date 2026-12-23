"""Unit tests for sharkninja.tracksuit._snowflake and its SQL scripts."""

# Tests exercise protected helpers of the module directly.
# pylint: disable=protected-access

import pathlib
import re
from collections.abc import Iterator
from unittest import mock

import pytest

from sharkninja.tracksuit import _constants, _snowflake

RUN_ID = "6ced9943-d607-462f-805b-82aaf4538d0e"
SQL_DIR = pathlib.Path(_snowflake.__file__).parent / "sql"


@pytest.fixture(name="client")
def fixture_client() -> _snowflake.Client:
    """A client on a fake connection."""
    return _snowflake.Client(mock.MagicMock(), mock.MagicMock())


@pytest.fixture(name="mock_script")
def fixture_mock_script(client: _snowflake.Client) -> Iterator[mock.MagicMock]:
    """The script runner of the client."""
    with mock.patch.object(client, "execute_domain_script") as mock_script:
        yield mock_script


class TestClient:
    """Tests for Client."""

    def test_create_table_names_the_schema_and_table(
        self, client: _snowflake.Client, mock_script: mock.MagicMock
    ) -> None:
        """The table goes in the Tracksuit schema."""
        client.create_table(_constants.FUNNEL)
        mock_script.assert_called_once_with(
            "create_table",
            {"schema_name": "TRACKSUIT", "table_name": "TRACKSUIT.FUNNEL"},
        )

    def test_copy_run_copies_the_folder_and_counts_the_run(
        self, client: _snowflake.Client, mock_script: mock.MagicMock
    ) -> None:
        """The count is of the rows that the run added."""
        mock_script.side_effect = [[], [(42,)]]
        loaded = client.copy_run(_constants.FUNNEL, "funnel/x/y", RUN_ID)
        assert loaded == 42
        assert mock_script.call_args_list == [
            mock.call(
                "copy_into_table",
                {
                    "table_name": "TRACKSUIT.FUNNEL",
                    "stage_name": _constants.STAGE_NAME,
                    "folder": "funnel/x/y",
                },
            ),
            mock.call(
                "count_run",
                {"table_name": "TRACKSUIT.FUNNEL", "run_id": RUN_ID},
            ),
        ]

    def test_copy_run_rejects_a_run_id_that_is_not_a_uuid(
        self, client: _snowflake.Client, mock_script: mock.MagicMock
    ) -> None:
        """The run id goes into SQL text, so it must be a UUID."""
        with pytest.raises(ValueError):
            client.copy_run(_constants.FUNNEL, "funnel", "x' OR '1'='1")
        mock_script.assert_not_called()

    @pytest.mark.parametrize("rows", [[], [{"row_count": 1}]])
    def test_copy_run_needs_a_count_row(
        self,
        client: _snowflake.Client,
        mock_script: mock.MagicMock,
        rows: list[object],
    ) -> None:
        """A count script that returns no tuple row is an error."""
        mock_script.side_effect = [[], rows]
        with pytest.raises(RuntimeError, match="Expected a result row"):
            client.copy_run(_constants.FUNNEL, "funnel", RUN_ID)

    def test_sql_dir_is_the_module_sql_dir(
        self, client: _snowflake.Client
    ) -> None:
        """The client reads its scripts from the module's sql folder."""
        assert client._domain_sql_dir == SQL_DIR
        assert client._schema_name == _constants.SCHEMA_NAME


class TestSqlScripts:
    """Tests for the SQL scripts."""

    def test_copy_select_matches_the_column_list(self) -> None:
        """COPY maps by position, so the SELECT must keep the column order.

        A SQL formatter can move columns in a SELECT list.
        """
        sql = (SQL_DIR / "copy_into_table.sql").read_text(encoding="utf-8")
        column_list = re.search(
            r"COPY INTO \{table_name\} \((.*?)\)", sql, re.S
        )
        assert column_list
        columns = [c.strip() for c in column_list.group(1).split(",")]
        aliases = re.findall(r"\bAS (\w+),?\n", sql.split("FROM (")[1])
        assert aliases == columns

    def test_table_has_every_copied_column(self) -> None:
        """The table and the COPY have the same columns."""
        create = (SQL_DIR / "create_table.sql").read_text(encoding="utf-8")
        copy = (SQL_DIR / "copy_into_table.sql").read_text(encoding="utf-8")
        table_columns = re.findall(r"^    (\w+) [A-Z_]+", create, re.M)
        copied = re.search(r"COPY INTO \{table_name\} \((.*?)\)", copy, re.S)
        assert copied
        assert table_columns == [c.strip() for c in copied.group(1).split(",")]
        assert "_loaded_at TIMESTAMP_TZ NOT NULL" in create
        assert "CREATE TABLE IF NOT EXISTS" in create

    @pytest.mark.parametrize(
        ("script", "mapping"),
        [
            ("create_table", {"schema_name": "S", "table_name": "S.T"}),
            (
                "copy_into_table",
                {"table_name": "S.T", "stage_name": "S.ST", "folder": "f"},
            ),
            ("count_run", {"table_name": "S.T", "run_id": RUN_ID}),
        ],
    )
    def test_scripts_take_exactly_the_given_fields(
        self, script: str, mapping: dict[str, str]
    ) -> None:
        """The mapping fills each placeholder. No literal brace remains."""
        sql = (SQL_DIR / f"{script}.sql").read_text(encoding="utf-8")
        body = "\n".join(
            line for line in sql.splitlines() if "sqlfluff" not in line
        )
        rendered = body.format_map(mapping)
        assert "{" not in rendered and "}" not in rendered
        assert set(re.findall(r"\{(\w+)\}", body)) == set(mapping)
