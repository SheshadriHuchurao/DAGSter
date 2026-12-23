"""Tests for the Verint assets."""

from unittest import mock

from sharkninja.verint import _constants
from sharkninja.verint.assets import verint_assets as va


def test_create_table_sql_contains_columns():
    """Ensure CREATE_VERINT_TABLE has expected column."""
    assert '"Record ID" VARCHAR(16777216)' in va.CREATE_VERINT_TABLE
    assert "{table_name}" in va.CREATE_VERINT_TABLE
    assert "_loaded_at TIMESTAMP_TZ" in va.CREATE_VERINT_TABLE
    assert "file_name VARCHAR(16777216)" in va.CREATE_VERINT_TABLE


def test_create_table_executes_sql():
    """create_table should execute formatted SQL."""
    cursor = mock.MagicMock()
    va.create_table(cursor)
    cursor.execute.assert_called_once()
    args = cursor.execute.call_args.args[0]
    assert _constants.TABLE_NAME in args


def test_copy_into_table_executes_sql():
    """copy_into_table should run COPY INTO statement."""
    cursor = mock.MagicMock()
    va.copy_into_table(cursor)
    cursor.execute.assert_called_once()
    assert "COPY INTO" in cursor.execute.call_args.args[0]
