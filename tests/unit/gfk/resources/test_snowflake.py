"""This module contains unit tests for the module `_snowflake`."""

import pathlib
from unittest import mock

import pytest

from sharkninja.gfk import _snowflake

# pylint: disable=redefined-outer-name
# To use a fixture, a parameter must have the same name.


@pytest.fixture
def client() -> _snowflake.Client:
    """A mock Snowflake client."""
    mock_logger = mock.MagicMock()
    mock_connection = mock.MagicMock()
    client = _snowflake.Client(mock_logger, mock_connection)
    client.execute_domain_script = mock.MagicMock()  # type: ignore
    return client


def test_create_table_declare_schema(client) -> None:
    """Tests the method `create_table_declare_schema`."""
    client.create_table_declare_schema("test_table")
    client.execute_domain_script.assert_called_once_with(
        "create_table_test_table"
    )


def test_copy_into_table(client) -> None:
    """Tests the method `copy_into_table`."""
    # Arrange
    file_paths = [
        pathlib.Path("/tmp/file1_brand.csv"),
        pathlib.Path("/tmp/file2_item.csv"),
        pathlib.Path("/tmp/file3_brand.csv"),
    ]
    file_name_end = "_brand.csv"
    stage_name = "test_stage"
    table_name = "test_table"

    # Invoke
    client.copy_into_table(file_paths, file_name_end, stage_name, table_name)

    # Assert
    expected_files = "'/tmp/file1_brand.csv', '/tmp/file3_brand.csv'"
    expected_mapping = {
        "table_name": table_name,
        "stage_name": stage_name,
        "files": expected_files,
    }
    client.execute_domain_script.assert_called_once_with(
        "copy_into_table", expected_mapping
    )


def test_copy_into_table_skips_copy_when_no_file_matches(
    client: _snowflake.Client,
) -> None:
    """Tests that the method `copy_into_table` does not copy without files."""
    file_paths = [pathlib.Path("/tmp/file2_item.csv")]

    client.copy_into_table(file_paths, "_brand.csv", "stage", "table")

    assert isinstance(client.execute_domain_script, mock.Mock)
    client.execute_domain_script.assert_not_called()
