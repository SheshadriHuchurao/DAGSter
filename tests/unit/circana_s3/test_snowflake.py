"""Unit tests for sharkninja.circana_s3._snowflake."""

import pathlib
from unittest import mock

import pytest

from sharkninja.circana_s3 import _snowflake
from sharkninja.common import snowflake as sn_snowflake


def _make_client() -> tuple[_snowflake.Client, mock.MagicMock]:
    """A Client with a mocked logger and connection."""
    circana_conn = mock.MagicMock()
    return _snowflake.Client(mock.MagicMock(), circana_conn), circana_conn


class TestClient:
    """Tests for the Circana Snowflake Client."""

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_create_history_table(self, mock_exec: mock.MagicMock) -> None:
        """The history table name is passed quoted."""
        _make_client()[0].create_history_table()
        mock_exec.assert_called_once_with(
            "create_history_table", {"history_table": '"_LOAD_HISTORY"'}
        )

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_get_loaded_etags(self, mock_exec: mock.MagicMock) -> None:
        """Rows come back as a key-to-ETag mapping for one table."""
        mock_exec.return_value = [("us/a.csv", '"e1"'), ("us/b.csv", '"e2"')]
        circana_etags = _make_client()[0].get_loaded_etags("CIRCANA_BRAND")
        assert circana_etags == {"us/a.csv": '"e1"', "us/b.csv": '"e2"'}
        assert mock_exec.call_args[0][1]["table_name_literal"] == (
            "CIRCANA_BRAND"
        )

    @pytest.mark.parametrize("count, expected", [(1, True), (0, False)])
    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_table_exists(
        self, mock_exec: mock.MagicMock, count: int, expected: bool
    ) -> None:
        """A table exists when information_schema counts it."""
        mock_exec.return_value = [(count,)]
        assert _make_client()[0].table_exists("CIRCANA_ITEM") is expected

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_create_table_from_staging(
        self, mock_exec: mock.MagicMock
    ) -> None:
        """The landing table is created from the staging table's shape."""
        _make_client()[0].create_table_from_staging("T", "_STG_T")
        mock_exec.assert_called_once_with(
            "create_table_from_staging",
            {
                "table_name": '"T"',
                "staging_table": '"_STG_T"',
                "loaded_at_column": '"_LOADED_AT"',
            },
        )

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_get_column_names(self, mock_exec: mock.MagicMock) -> None:
        """Column names come back in order."""
        mock_exec.return_value = [("BRAND",), ("DOLLARS",)]
        assert _make_client()[0].get_column_names("T") == ["BRAND", "DOLLARS"]

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_add_varchar_column(self, mock_exec: mock.MagicMock) -> None:
        """Column names that start with a digit are quoted."""
        _make_client()[0].add_varchar_column("T", "2_IN_1")
        mock_exec.assert_called_once_with(
            "add_varchar_column",
            {"table_name": '"T"', "column_name": '"2_IN_1"'},
        )

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_load_file_escapes_literals(
        self, mock_exec: mock.MagicMock
    ) -> None:
        """File names and keys with quotes are escaped for SQL literals."""
        _make_client()[0].load_file(
            "T",
            "_STG_T",
            ["BRAND", "_FILE_SOURCE"],
            {
                "key": "us/o'brien.csv",
                "etag": '"e1"',
                "file_source": "o'brien.csv",
            },
        )
        circana_mapping = mock_exec.call_args[0][1]
        assert circana_mapping["column_list"] == '"BRAND", "_FILE_SOURCE"'
        assert circana_mapping["s3_key"] == "us/o''brien.csv"
        assert circana_mapping["file_source"] == "o''brien.csv"
        assert circana_mapping["raw_filename"] == (
            "s3://sn-prod-circana/us/o''brien.csv"
        )
        assert circana_mapping["etag"] == '"e1"'

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_same_named_files_in_other_prefixes_delete_separately(
        self, mock_exec: mock.MagicMock
    ) -> None:
        """A file name repeated under another prefix gets its own delete key,
        so loading or reloading one never removes the other's rows.
        """
        circana_client = _make_client()[0]
        for key in (
            "us/Coffee_Brand Level.csv",
            "canada/Coffee_Brand Level.csv",
        ):
            circana_client.load_file(
                "T",
                "_STG_T",
                ["BRAND"],
                {
                    "key": key,
                    "etag": "e",
                    "file_source": "Coffee_Brand Level.csv",
                },
            )
        delete_keys = [
            c[0][1]["raw_filename"] for c in mock_exec.call_args_list
        ]
        assert delete_keys == [
            "s3://sn-prod-circana/us/Coffee_Brand Level.csv",
            "s3://sn-prod-circana/canada/Coffee_Brand Level.csv",
        ]
        assert all(
            c[0][1]["raw_filename_column"] == '"_RAW_FILENAME"'
            for c in mock_exec.call_args_list
        )

    @mock.patch.object(
        _snowflake.Client,
        "execute_domain_script",
        side_effect=RuntimeError("boom"),
    )
    def test_load_file_rolls_back_on_failure(
        self, _mock_exec: mock.MagicMock
    ) -> None:
        """A failed load rolls back the open transaction and re-raises."""
        circana_client, circana_conn = _make_client()
        with pytest.raises(RuntimeError, match="boom"):
            circana_client.load_file(
                "T",
                "_STG_T",
                ["BRAND"],
                {"key": "k", "etag": "e", "file_source": "f"},
            )
        circana_conn.rollback.assert_called_once()


class TestScriptsRender:
    """Runs every client method through the real script formatting, so a
    placeholder the client does not supply fails here, not in production.
    """

    def test_every_script_renders_with_client_mapping(self) -> None:
        """Each sql/ script formats without a missing key, and every script
        is reached by some client method.
        """
        circana_conn = mock.MagicMock()
        circana_conn.execute_stream.return_value = [[("1", "e")]]
        circana_client = _snowflake.Client(mock.MagicMock(), circana_conn)

        with mock.patch.object(
            _snowflake.Client,
            "_execute_script",
            autospec=True,
            side_effect=sn_snowflake.BaseClient._execute_script,  # pylint: disable=protected-access
        ) as spy:
            circana_client.create_history_table()
            circana_client.get_loaded_etags("T")
            circana_client.table_exists("T")
            circana_client.create_table_from_staging("T", "_STG_T")
            circana_client.get_column_names("T")
            circana_client.add_varchar_column("T", "NEW")
            circana_client.load_file(
                "T",
                "_STG_T",
                ["BRAND"],
                {"key": "us/a.csv", "etag": "e", "file_source": "a.csv"},
            )

        rendered = {c.args[2] for c in spy.call_args_list}
        sql_dir = pathlib.Path(_snowflake.__file__).parent / "sql"
        assert rendered == {p.stem for p in sql_dir.glob("*.sql")}
