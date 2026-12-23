"""Tests for the module `_common`."""

from unittest import mock

import dagster
from sharkninja.gfk.assets import _common


def test_log_row_count_attaches_metadata() -> None:
    """Tests that log_row_count logs and attaches the target table and count."""
    mock_cursor = mock.MagicMock()
    mock_cursor.fetchone.return_value = ("DATA_LAKE", "GFK", 42)
    mock_connection = mock.MagicMock()
    mock_connection.cursor.return_value.__enter__.return_value = mock_cursor
    context = mock.MagicMock(spec=dagster.AssetExecutionContext)
    context.log = mock.MagicMock()

    _common.log_row_count(mock_connection, "my_table", context)

    mock_cursor.execute.assert_called_once_with(
        "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA(), COUNT(*) FROM my_table"
    )
    context.log.info.assert_called_once_with(
        "Loaded 42 records into database=DATA_LAKE schema=GFK table=my_table"
    )
    context.add_output_metadata.assert_called_once_with(
        {
            "total_records": 42,
            "database": "DATA_LAKE",
            "schema": "GFK",
            "table_name": "my_table",
        }
    )


def test_log_row_count_handles_empty_result() -> None:
    """Tests that log_row_count defaults to 0 when fetchone returns None."""
    mock_cursor = mock.MagicMock()
    mock_cursor.fetchone.return_value = None
    mock_connection = mock.MagicMock()
    mock_connection.cursor.return_value.__enter__.return_value = mock_cursor
    context = mock.MagicMock(spec=dagster.AssetExecutionContext)

    _common.log_row_count(mock_connection, "empty_table", context)

    mock_cursor.execute.assert_called_once_with(
        "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA(), COUNT(*) FROM empty_table"
    )
    context.add_output_metadata.assert_called_once_with(
        {
            "total_records": 0,
            "database": "None",
            "schema": "None",
            "table_name": "empty_table",
        }
    )
