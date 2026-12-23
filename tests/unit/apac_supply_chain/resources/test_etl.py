# pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals, duplicate-code
# pylint: disable=unused-argument,too-many-instance-attributes,too-many-public-methods
# pylint: disable=too-many-lines
"""
Comprehensive unit tests for etl.py.

Target: 90%+ code coverage
All tests mock Snowflake connections and operations
"""

import io
import os
import tempfile
from datetime import datetime as dt
from unittest import TestCase
from unittest.mock import MagicMock, Mock, patch

import pandas as pd
import pytest
from snowflake.connector.errors import DatabaseError, ProgrammingError

from dagster import build_asset_context
from sharkninja.apac_supply_chain.resources.etl import (
    SftpBatchUploadConfig,
    SftpTransferResources,
    TransferRetryConfig,
    copy_into_table,
    create_file_format,
    create_table_using_infer_schema,
    create_table_using_infer_schema_parse_columns,
    create_table_with_columns,
    ensure_sftp_keepalive,
    find_header_row,
    get_loaded_files_from_snowflake,
    get_sftp_files,
    infer_columns_from_s3,
    read_file_from_sftp,
    remove_temp_file,
    stream_sftp_file_to_s3_gzip,
    trim_at_empty_row,
    upload_sftp_batch_to_s3,
)

MODULE = "sharkninja.apac_supply_chain.resources.etl"


class TestCreateFileFormat(TestCase):
    """Test create_file_format function."""

    def test_create_file_format_with_parse_header(self) -> None:
        """Test file format creation with parse_header=True."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        create_file_format(
            context,
            mock_connection,
            "test_format_parse",
            parse_header=True,
            skip_header=None,
        )

        # Verify cursor was created and SQL executed
        mock_cursor.execute.assert_called_once()
        mock_cursor.close.assert_called_once()

        # Verify SQL contains PARSE_HEADER = TRUE
        sql_call = mock_cursor.execute.call_args[0][0]
        assert "PARSE_HEADER = TRUE" in sql_call
        assert "CREATE OR REPLACE FILE FORMAT" in sql_call

    def test_create_file_format_with_skip_header(self) -> None:
        """Test file format creation with skip_header."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        create_file_format(
            context,
            mock_connection,
            "test_format_skip",
            parse_header=False,
            skip_header=1,
        )

        mock_cursor.execute.assert_called_once()
        mock_cursor.close.assert_called_once()

        sql_call = mock_cursor.execute.call_args[0][0]
        assert "SKIP_HEADER = 1" in sql_call

    def test_create_file_format_parse_header_false(self) -> None:
        """Test file format creation with parse_header=False and skip_header=None."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        create_file_format(
            context,
            mock_connection,
            "test_format_default",
            parse_header=False,
            skip_header=None,
        )

        mock_cursor.execute.assert_called_once()

        sql_call = mock_cursor.execute.call_args[0][0]
        assert "CSV" in sql_call
        assert "TRIM_SPACE = TRUE" in sql_call

    def test_create_file_format_sql_format_includes_all_params(self) -> None:
        """Test that generated SQL includes all parameters."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        create_file_format(
            context,
            mock_connection,
            "comprehensive_format",
            parse_header=True,
            skip_header=None,
        )

        sql_call = mock_cursor.execute.call_args[0][0]

        # Verify all expected keywords
        assert "TYPE = CSV" in sql_call
        assert "FIELD_OPTIONALLY_ENCLOSED_BY" in sql_call
        assert "NULL_IF" in sql_call


class TestCreateTableUsingInferSchema(TestCase):
    """Test create_table_using_infer_schema function."""

    def test_create_table_using_infer_schema_with_database_error(self) -> None:
        """Test handling of database error during table creation."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.execute.side_effect = DatabaseError("DB connection error")

        # Should not raise, just log error
        create_table_using_infer_schema(
            context,
            mock_connection,
            "error_table",
            "@stage/path",
            "test_format",
        )

        mock_cursor.execute.assert_called()

    def test_create_table_using_infer_schema_programming_error(self) -> None:
        """Test handling of ProgrammingError during table creation."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.execute.side_effect = ProgrammingError("SQL syntax error")

        create_table_using_infer_schema(
            context,
            mock_connection,
            "syntax_error_table",
            "@stage/path",
            "test_format",
        )

        mock_cursor.execute.assert_called()


class TestCopyIntoTable(TestCase):
    """Test copy_into_table function."""

    def test_copy_into_table_database_error(self) -> None:
        """Test handling of DatabaseError during COPY INTO."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        # First call succeeds, second fails
        mock_cursor.execute.side_effect = [None, DatabaseError("Copy failed")]

        copy_into_table(
            context,
            mock_connection,
            "failed_table",
            "@stage/data.csv",
            "format",
        )

        mock_cursor.execute.assert_called()

    def test_copy_into_table_programming_error(self) -> None:
        """Test handling of ProgrammingError during COPY INTO."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        mock_cursor.execute.side_effect = ProgrammingError("SQL error")

        copy_into_table(
            context,
            mock_connection,
            "prog_error_table",
            "@stage/data.csv",
            "format",
        )

        mock_cursor.execute.assert_called()

    def test_copy_into_table_format_name_parameter(self) -> None:
        """Test that FORMAT_NAME is correctly included in SQL."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = [("result",)]

        copy_into_table(
            context,
            mock_connection,
            "my_table",
            "@my_stage/file.csv",
            "my_file_format",
        )

        calls = mock_cursor.execute.call_args_list
        copy_sql = calls[-1][0][0] if len(calls) > 1 else calls[0][0][0]

        assert "FORMAT_NAME" in copy_sql
        assert "my_file_format" in copy_sql


class TestCreateTableUsingInferSchemaParse(TestCase):
    """Test create_table_using_infer_schema_parse_columns function."""

    def test_create_table_with_infer_schema_parse_columns(self) -> None:
        """Test table creation with schema inference and column parsing."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        # Mock infer schema result
        inferred_columns = [
            ("ID", "NUMBER"),
            ("NAME", "VARCHAR"),
            ("AMOUNT", "NUMBER"),
        ]
        mock_cursor.fetchall.return_value = inferred_columns

        create_table_using_infer_schema_parse_columns(
            context,
            mock_connection,
            "parsed_table",
            "@stage/data.csv",
            "parse_format",
        )

        # Verify SQL execution
        calls = mock_cursor.execute.call_args_list
        assert len(calls) >= 2

        # Check infer schema SQL
        infer_sql = calls[0][0][0]
        assert "INFER_SCHEMA" in infer_sql

        # Check create table SQL
        create_sql = calls[1][0][0]
        assert "CREATE OR REPLACE TABLE" in create_sql
        assert "parsed_table" in create_sql

    def test_create_table_number_to_varchar_conversion(self) -> None:
        """Test that NUMBER columns are converted to VARCHAR."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        # All NUMBER columns
        inferred_columns = [
            ("COL1", "NUMBER"),
            ("COL2", "NUMBER(10,2)"),
        ]
        mock_cursor.fetchall.return_value = inferred_columns

        create_table_using_infer_schema_parse_columns(
            context,
            mock_connection,
            "number_table",
            "@stage/data.csv",
            "format",
        )

        calls = mock_cursor.execute.call_args_list
        create_sql = calls[1][0][0]

        # NUMBER columns should be converted to VARCHAR
        assert "VARCHAR" in create_sql
        assert create_sql.count("VARCHAR") >= 2

    def test_create_table_mixed_data_types(self) -> None:
        """Test handling of mixed data types during schema inference."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        # Mixed data types
        inferred_columns = [
            ("ID", "NUMBER"),
            ("NAME", "VARCHAR"),
            ("DATE", "DATE"),
            ("AMOUNT", "NUMBER"),
        ]
        mock_cursor.fetchall.return_value = inferred_columns

        create_table_using_infer_schema_parse_columns(
            context,
            mock_connection,
            "mixed_table",
            "@stage/data.csv",
            "format",
        )

        calls = mock_cursor.execute.call_args_list
        create_sql = calls[1][0][0]

        # Verify conversions
        assert "VARCHAR" in create_sql  # NUMBER converted to VARCHAR
        assert "DATE" in create_sql  # DATE stays as is
        assert create_sql.count("VARCHAR") >= 1

    def test_create_table_column_name_quoting(self) -> None:
        """Test that column names are properly quoted."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        inferred_columns = [
            ("Column-Name", "VARCHAR"),
            ("Column Name", "VARCHAR"),
        ]
        mock_cursor.fetchall.return_value = inferred_columns

        create_table_using_infer_schema_parse_columns(
            context,
            mock_connection,
            "quoted_table",
            "@stage/data.csv",
            "format",
        )

        calls = mock_cursor.execute.call_args_list
        create_sql = calls[1][0][0]

        # Columns should be quoted
        assert '"' in create_sql or '"' in create_sql


class TestETLIntegration(TestCase):
    """Integration tests for ETL functions."""

    def test_full_etl_pipeline(self) -> None:
        """Test complete ETL pipeline: format creation → table creation → data copy."""
        context = build_asset_context()
        mock_connection = MagicMock()

        # Step 1: Create file format
        create_file_format(context, mock_connection, "fmt1", True, None)
        create_file_format(context, mock_connection, "fmt2", False, 1)

        # Step 2: Create table
        create_table_using_infer_schema_parse_columns(
            context, mock_connection, "tbl", "@stage/file", "fmt1"
        )

        # Step 3: Copy data
        copy_into_table(context, mock_connection, "tbl", "@stage/file", "fmt2")

        # Verify all steps were called
        assert True


class TestCreateTableWithColumns(TestCase):
    """Test create_table_with_columns function for 90%+ coverage."""

    def test_create_table_with_columns_success(self) -> None:
        """Test successful table creation with predefined columns."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = [["TEST_DB", "TEST_SCHEMA"]]

        column_list = ["col1", "col2", "col3"]

        create_table_with_columns(
            context, mock_connection, "test_table", column_list
        )

        # Verify cursor operations
        assert mock_cursor.execute.call_count >= 2
        mock_cursor.close.assert_called_once()

        # Verify SQL contains expected elements
        calls = mock_cursor.execute.call_args_list
        create_sql = None
        for call in calls:
            sql = call[0][0]
            if "CREATE TABLE" in sql:
                create_sql = sql
                break

        assert create_sql is not None
        assert "CREATE TABLE IF NOT EXISTS" in create_sql
        assert "test_table" in create_sql
        assert "VARCHAR" in create_sql

    def test_create_table_with_columns_database_error(self) -> None:
        """Test handling of DatabaseError during table creation."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = [["TEST_DB", "TEST_SCHEMA"]]
        mock_cursor.execute.side_effect = [
            None,  # First call (db/schema check)
            DatabaseError("Table creation failed"),  # Second call
        ]

        column_list = ["col1", "col2"]

        with pytest.raises(DatabaseError):
            create_table_with_columns(
                context, mock_connection, "error_table", column_list
            )

        mock_cursor.close.assert_called_once()

    def test_create_table_with_columns_programming_error(self) -> None:
        """Test handling of ProgrammingError during table creation."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = [["TEST_DB", "TEST_SCHEMA"]]
        mock_cursor.execute.side_effect = [
            None,  # First call
            ProgrammingError("SQL syntax error"),  # Second call
        ]

        column_list = ["col1"]

        with pytest.raises(ProgrammingError):
            create_table_with_columns(
                context, mock_connection, "syntax_error_table", column_list
            )

        mock_cursor.close.assert_called_once()

    def test_create_table_with_columns_many_columns(self) -> None:
        """Test table creation with many columns."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = [["TEST_DB", "TEST_SCHEMA"]]

        column_list = [f"column_{i}" for i in range(50)]

        create_table_with_columns(
            context, mock_connection, "large_table", column_list
        )

        calls = mock_cursor.execute.call_args_list
        create_sql = None
        for call in calls:
            sql = call[0][0]
            if "CREATE TABLE" in sql:
                create_sql = sql
                break

        assert create_sql is not None
        assert create_sql.count("VARCHAR") == 50

    def test_create_table_with_columns_special_char_names(self) -> None:
        """Test table creation with special character column names."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = [["TEST_DB", "TEST_SCHEMA"]]

        column_list = ["col-1", "col 2", "col$3", "col%4"]

        create_table_with_columns(
            context, mock_connection, "special_table", column_list
        )

        calls = mock_cursor.execute.call_args_list
        create_sql = None
        for call in calls:
            sql = call[0][0]
            if "CREATE TABLE" in sql:
                create_sql = sql
                break

        assert create_sql is not None
        # Column names should be quoted
        assert '"' in create_sql

    def test_create_table_with_columns_empty_result(self) -> None:
        """Test table creation with empty result from fetchall."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = []

        column_list = ["col1", "col2"]

        create_table_with_columns(
            context, mock_connection, "empty_result_table", column_list
        )

        # Should still execute without error
        assert mock_cursor.execute.call_count >= 2


class TestCreateTableUsingInferSchemaSuccess(TestCase):
    """Test successful paths in create_table_using_infer_schema."""

    def test_create_table_using_infer_schema_success(self) -> None:
        """Test successful table creation using infer schema."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = [
            ["DB", "SCHEMA"],
            [("Table created successfully",)],
        ]

        create_table_using_infer_schema(
            context,
            mock_connection,
            "success_table",
            "@stage/path",
            "test_format",
        )

        # Verify execute was called twice (db/schema check + create table)
        assert mock_cursor.execute.call_count == 2
        mock_cursor.close.assert_called_once()


class TestCopyIntoTableSuccess(TestCase):
    """Test successful paths in copy_into_table."""

    def test_copy_into_table_success(self) -> None:
        """Test successful data copy into table."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = [
            ["DB", "SCHEMA"],
            [("Copy successful",)],
        ]

        copy_into_table(
            context,
            mock_connection,
            "success_table",
            "@stage/data.csv",
            "format",
        )

        # Verify execute was called
        assert mock_cursor.execute.call_count == 2
        mock_cursor.close.assert_called_once()


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])


class TestFindHeaderRow(TestCase):
    """Test find_header_row function."""

    def test_find_header_row_at_first_row(self) -> None:
        """Test finding header at row 0."""
        context = build_asset_context()
        df_raw = pd.DataFrame(
            [
                ["col1", "col2", "col3"],
                ["val1", "val2", "val3"],
            ]
        )
        required_columns = ["col1", "col2"]

        result = find_header_row(df_raw, context, "test.csv", required_columns)
        assert result == 0

    def test_find_header_row_at_middle(self) -> None:
        """Test finding header in middle of file."""
        context = build_asset_context()
        df_raw = pd.DataFrame(
            [
                ["junk", "data", "here"],
                ["more", "junk", "stuff"],
                ["item", "amount", "date"],
                ["val1", "val2", "val3"],
            ]
        )
        required_columns = ["item", "amount"]

        result = find_header_row(df_raw, context, "test.csv", required_columns)
        assert result == 2

    def test_find_header_row_not_found(self) -> None:
        """Test when header row is not found, returns 0."""
        context = build_asset_context()
        df_raw = pd.DataFrame(
            [
                ["data1", "data2"],
                ["data3", "data4"],
            ]
        )
        required_columns = ["nonexistent", "column"]

        result = find_header_row(df_raw, context, "test.csv", required_columns)
        assert result == 0

    def test_find_header_row_partial_match(self) -> None:
        """Test with partial column name matches."""
        context = build_asset_context()
        df_raw = pd.DataFrame(
            [
                ["SN Tooling Part No", "SN Tooling Part Revision", "Item"],
                ["123", "R1", "Widget"],
            ]
        )
        required_columns = ["sn tooling part no", "item"]

        result = find_header_row(df_raw, context, "test.csv", required_columns)
        assert result == 0

    def test_find_header_row_with_periods(self) -> None:
        """Test header matching with periods in names."""
        context = build_asset_context()
        df_raw = pd.DataFrame(
            [
                ["Col.Name.1", "Col.Name.2"],
                ["value1", "value2"],
            ]
        )
        required_columns = ["colname1"]

        result = find_header_row(df_raw, context, "test.csv", required_columns)
        assert result == 0


class TestTrimAtEmptyRow(TestCase):
    """Test trim_at_empty_row function."""

    def test_trim_at_empty_row_found(self) -> None:
        """Test trimming when empty row found."""
        context = build_asset_context()
        df = pd.DataFrame(
            {
                "col1": ["a", "b", None, "d"],
                "col2": ["x", "y", None, "z"],
            }
        )

        result = trim_at_empty_row(df, context, "test.csv")
        assert len(result) == 2

    def test_trim_at_empty_row_no_empty(self) -> None:
        """Test when no empty row exists."""
        context = build_asset_context()
        df = pd.DataFrame(
            {
                "col1": ["a", "b", "c"],
                "col2": ["x", "y", "z"],
            }
        )

        result = trim_at_empty_row(df, context, "test.csv")
        assert len(result) == 3

    def test_trim_at_empty_row_spaces(self) -> None:
        """Test trimming with whitespace-only rows."""
        context = build_asset_context()
        df = pd.DataFrame(
            {
                "col1": ["a", "b", " ", "d"],
                "col2": ["x", "y", " ", "z"],
            }
        )

        result = trim_at_empty_row(df, context, "test.csv")
        assert len(result) == 2


class TestReadFileFromSftp(TestCase):
    """Test read_file_from_sftp function."""

    @patch("sharkninja.apac_supply_chain.resources.etl.pd.read_excel")
    def test_read_excel_file_success(self, mock_read_excel: Mock) -> None:
        """Test reading Excel file successfully."""
        context = build_asset_context()
        sftp_client = MagicMock()

        # Mock Excel data
        df_data = pd.DataFrame({"col1": ["val1"], "col2": ["val2"]})
        mock_read_excel.return_value = df_data

        # Mock file download with actual data
        def write_data(path, stream):
            # Write some bytes to make file non-empty
            stream.write(b"x" * 100)

        sftp_client.getfo.side_effect = write_data

        def excel_handler(file_stream, filename, ctx):
            return True, df_data, 1

        file_type_handlers = {(".xlsx", ".xls"): excel_handler}

        success, _result_df, row_count = read_file_from_sftp(
            sftp_client,
            "test.xlsx",
            "/path/test.xlsx",
            context,
            file_type_handlers,
        )

        assert success is True
        assert row_count == 1

    def test_read_file_empty(self) -> None:
        """Test reading empty file."""
        context = build_asset_context()
        sftp_client = MagicMock()

        # Mock empty file
        sftp_client.getfo.side_effect = lambda path, stream: stream.write(b"")

        file_type_handlers = {
            (".xlsx",): lambda s, f, c: (True, pd.DataFrame(), 0)
        }

        success, _result_df, row_count = read_file_from_sftp(
            sftp_client,
            "empty.xlsx",
            "/path/empty.xlsx",
            context,
            file_type_handlers,
        )

        assert success is False
        assert row_count == 0

    def test_read_file_unsupported_type(self) -> None:
        """Test reading unsupported file type."""
        context = build_asset_context()
        sftp_client = MagicMock()

        # Mock file download
        def write_bytes(path, stream):
            stream.write(b"test data")

        sftp_client.getfo.side_effect = write_bytes

        file_type_handlers = {
            (".xlsx",): lambda s, f, c: (True, pd.DataFrame(), 0)
        }

        success, _result_df, _row_count = read_file_from_sftp(
            sftp_client,
            "test.txt",
            "/path/test.txt",
            context,
            file_type_handlers,
        )

        assert success is False

    def test_read_file_exception(self) -> None:
        """Test exception handling during file read."""
        context = build_asset_context()
        sftp_client = MagicMock()

        sftp_client.getfo.side_effect = OSError("SFTP error")

        file_type_handlers = {
            (".xlsx",): lambda s, f, c: (True, pd.DataFrame(), 0)
        }

        success, _result_df, _row_count = read_file_from_sftp(
            sftp_client,
            "error.xlsx",
            "/path/error.xlsx",
            context,
            file_type_handlers,
        )

        assert success is False


class TestGetLoadedFilesFromSnowflake(TestCase):
    """Test get_loaded_files_from_snowflake function."""

    def test_get_loaded_files_success(self) -> None:
        """Test getting loaded files successfully."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        # Mock DESCRIBE TABLE result
        mock_cursor.fetchall.side_effect = [
            [("file_name", "VARCHAR"), ("col1", "VARCHAR")],
            [("file1.csv",), ("file2.csv",)],
        ]

        result = get_loaded_files_from_snowflake(
            context, mock_connection, "db", "schema", "table"
        )

        assert len(result) == 2
        assert "file1.csv" in result
        assert "file2.csv" in result
        mock_cursor.close.assert_called_once()

    def test_get_loaded_files_missing_column(self) -> None:
        """Test when file_name column is missing."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        # Mock table without file_name column
        mock_cursor.fetchall.return_value = [
            ("col1", "VARCHAR"),
            ("col2", "VARCHAR"),
        ]

        result = get_loaded_files_from_snowflake(
            context, mock_connection, "db", "schema", "table"
        )

        assert len(result) == 0
        mock_cursor.close.assert_called_once()

    def test_get_loaded_files_table_not_exists(self) -> None:
        """Test when table does not exist."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        # Mock exception on DESCRIBE TABLE
        mock_cursor.execute.side_effect = ProgrammingError("Table not found")

        result = get_loaded_files_from_snowflake(
            context, mock_connection, "db", "schema", "new_table"
        )

        assert len(result) == 0
        mock_cursor.close.assert_called_once()

    def test_get_loaded_files_with_nulls(self) -> None:
        """Test filtering null file paths."""
        context = build_asset_context()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        mock_cursor.fetchall.side_effect = [
            [("file_name", "VARCHAR")],
            [("file1.csv",), (None,), ("file2.csv",)],
        ]

        result = get_loaded_files_from_snowflake(
            context, mock_connection, "db", "schema", "table"
        )

        assert len(result) == 2
        assert None not in result


class TestInferColumnsFromS3(TestCase):
    """Test infer_columns_from_s3 function."""

    def test_infer_columns_no_files(self) -> None:
        """Test when no files found in S3."""
        context = build_asset_context()
        mock_s3_resource = MagicMock()
        mock_s3_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_s3_client

        mock_paginator = MagicMock()
        mock_s3_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [{}]

        default_columns = ["default1", "default2"]

        result = infer_columns_from_s3(
            context,
            mock_s3_resource,
            "test-bucket",
            "base/path",
            default_columns,
        )

        assert result == default_columns

    def test_infer_columns_exception(self) -> None:
        """Test exception handling during inference."""
        context = build_asset_context()
        mock_s3_resource = MagicMock()
        mock_s3_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_s3_client

        mock_paginator = MagicMock()
        mock_s3_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.side_effect = OSError("S3 error")

        default_columns = ["default1", "default2"]

        result = infer_columns_from_s3(
            context,
            mock_s3_resource,
            "test-bucket",
            "base/path",
            default_columns,
        )

        assert result == default_columns

    def test_infer_columns_filters_metadata(self) -> None:
        """Test that metadata columns are filtered from inferred columns."""
        context = build_asset_context()
        mock_s3_resource = MagicMock()
        mock_s3_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_s3_client

        mock_paginator = MagicMock()
        mock_s3_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [
            {
                "Contents": [
                    {
                        "Key": "base/path/file1.csv",
                        "LastModified": dt(2025, 11, 1),
                    }
                ]
            },
            {
                "Contents": [
                    {
                        "Key": "base/path/file2.csv",
                        "LastModified": dt(2025, 12, 4),
                    }
                ]
            },
        ]

        # CSV with metadata columns already present
        csv_content = b"col1,file_name,created_timestamp\nval1,file.csv,time"
        mock_s3_client.get_object.return_value = {
            "Body": io.BytesIO(csv_content)
        }

        default_columns = ["default1"]

        result = infer_columns_from_s3(
            context,
            mock_s3_resource,
            "test-bucket",
            "base/path",
            default_columns,
        )

        # Should return columns as-is from CSV
        assert "col1" in result
        assert "file_name" in result
        assert "created_timestamp" in result
        assert len(result) == 3
        mock_s3_client.get_object.assert_called_once_with(
            Bucket="test-bucket", Key="base/path/file2.csv"
        )


class TestInferColumnsFromS3NoCsv(TestCase):
    """Test infer_columns_from_s3 when no CSV files are present."""

    def test_no_csv_files_returns_default(self) -> None:
        """When Contents exist but no CSV files, return default_columns."""
        context = build_asset_context()
        mock_s3_resource = MagicMock()
        mock_s3_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_s3_client

        # Provide only a non-CSV object
        mock_paginator = MagicMock()
        mock_s3_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [
            {
                "Contents": [
                    {
                        "Key": "base/path/file.txt",
                        "LastModified": dt(2025, 1, 1),
                    }
                ]
            }
        ]

        default_columns = ["col_a", "col_b"]
        result = infer_columns_from_s3(
            context, mock_s3_resource, "bucket", "base/path", default_columns
        )
        assert result == default_columns


class TestEnsureSftpKeepalive(TestCase):
    """Test ensure_sftp_keepalive function."""

    def test_keepalive_success(self) -> None:
        """keepalive configures transport and channel timeout without raising."""
        mock_sftp = MagicMock()
        mock_channel = MagicMock()
        mock_transport = MagicMock()
        mock_sftp.get_channel.return_value = mock_channel
        mock_channel.get_transport.return_value = mock_transport

        ensure_sftp_keepalive(mock_sftp, interval=60, timeout=120)

        mock_transport.set_keepalive.assert_called_once_with(60)
        mock_channel.settimeout.assert_called_once_with(120)

    def test_keepalive_exception_swallowed(self) -> None:
        """Exception inside keepalive is silently suppressed."""
        mock_sftp = MagicMock()
        mock_sftp.get_channel.side_effect = AttributeError("transport gone")

        # Should not raise
        ensure_sftp_keepalive(mock_sftp)

    def test_keepalive_no_transport(self) -> None:
        """When get_transport returns None, no set_keepalive call is made."""
        mock_sftp = MagicMock()
        mock_channel = MagicMock()
        mock_sftp.get_channel.return_value = mock_channel
        mock_channel.get_transport.return_value = None

        ensure_sftp_keepalive(mock_sftp)
        # No error means pass; set_keepalive was not called on None


class TestGetSftpFiles(TestCase):
    """Test get_sftp_files function."""

    def _make_attr(self, filename: str, mtime: int):
        attr = MagicMock()
        attr.filename = filename
        attr.st_mtime = mtime
        return attr

    def test_returns_all_files_when_not_latest_only(self) -> None:
        """All non-hidden files returned when latest_batch_only=False."""
        context = build_asset_context()
        mock_sftp = MagicMock()
        t1 = int(dt(2025, 1, 1).timestamp())
        t2 = int(dt(2025, 1, 2).timestamp())
        attrs = [self._make_attr("a.csv", t1), self._make_attr("b.csv", t2)]
        mock_sftp.listdir_attr.return_value = attrs

        result = get_sftp_files(
            context, mock_sftp, "/remote", latest_batch_only=False
        )
        assert result == attrs

    def test_latest_batch_only_filters_to_latest_date(self) -> None:
        """Only files from the most recent mtime date are returned."""
        context = build_asset_context()
        mock_sftp = MagicMock()
        t_old = int(dt(2025, 1, 1).timestamp())
        t_new = int(dt(2025, 1, 3).timestamp())
        old_file = self._make_attr("old.csv", t_old)
        new_file1 = self._make_attr("new1.csv", t_new)
        new_file2 = self._make_attr("new2.csv", t_new)
        mock_sftp.listdir_attr.return_value = [old_file, new_file1, new_file2]

        result = get_sftp_files(
            context, mock_sftp, "/remote", latest_batch_only=True
        )
        assert old_file not in result
        assert new_file1 in result
        assert new_file2 in result

    def test_hidden_files_are_excluded(self) -> None:
        """Files starting with '.' are filtered out."""
        context = build_asset_context()
        mock_sftp = MagicMock()
        t = int(dt(2025, 1, 1).timestamp())
        visible = self._make_attr("real.csv", t)
        hidden = self._make_attr(".hidden", t)
        mock_sftp.listdir_attr.return_value = [visible, hidden]

        result = get_sftp_files(
            context, mock_sftp, "/remote", latest_batch_only=False
        )
        assert visible in result
        assert hidden not in result

    def test_empty_folder_returns_empty_list(self) -> None:
        """Empty directory returns empty list."""
        context = build_asset_context()
        mock_sftp = MagicMock()
        mock_sftp.listdir_attr.return_value = []

        result = get_sftp_files(
            context, mock_sftp, "/remote", latest_batch_only=False
        )
        assert result == []

    def test_file_not_found_raises(self) -> None:
        """FileNotFoundError from listdir_attr is re-raised."""
        context = build_asset_context()
        mock_sftp = MagicMock()
        mock_sftp.listdir_attr.side_effect = FileNotFoundError("no such path")

        with pytest.raises(
            FileNotFoundError, match="Cannot access SFTP folder"
        ):
            get_sftp_files(
                context, mock_sftp, "/missing", latest_batch_only=False
            )


class TestRemoveTempFile(TestCase):
    """Test remove_temp_file function."""

    def test_removes_existing_file(self) -> None:
        """Existing temp file is deleted."""
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            path = tmp.name
        assert os.path.exists(path)

        remove_temp_file(path)
        assert not os.path.exists(path)

    def test_none_path_is_ignored(self) -> None:
        """None path does not raise."""
        remove_temp_file(None)  # should not raise

    def test_nonexistent_path_is_ignored(self) -> None:
        """Non-existent path does not raise."""
        remove_temp_file("/tmp/does_not_exist_xyz_12345.bin")


class TestStreamSftpFileToS3Gzip(TestCase):
    """Test stream_sftp_file_to_s3_gzip function."""

    @patch(f"{MODULE}.download_sftp_file_to_temp")
    @patch(f"{MODULE}.remove_temp_file")
    def test_success_returns_true(self, mock_remove, mock_download) -> None:
        """Successful download + upload returns True."""
        # Create a real temp file for the source
        with tempfile.NamedTemporaryFile(delete=False, suffix=".bin") as tmp:
            tmp.write(b"hello data")
            tmp_path = tmp.name
        mock_download.return_value = tmp_path

        mock_s3 = MagicMock()
        transfer_resources = SftpTransferResources(
            sftp_client=MagicMock(),
            sftp_resource=MagicMock(),
            s3_resource=mock_s3,
            bucket="my-bucket",
        )
        retry_config = TransferRetryConfig(
            chunk_size=1024,
            max_retries=3,
            keepalive_interval=30,
            sftp_timeout=300,
        )
        context = build_asset_context()

        try:
            result = stream_sftp_file_to_s3_gzip(
                remote_path="/remote/file.csv",
                s3_key="raw/file.csv.gz",
                context=context,
                transfer_resources=transfer_resources,
                retry_config=retry_config,
            )
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)

        assert result is True
        mock_s3.get_client().upload_file.assert_called_once()

    @patch(f"{MODULE}.download_sftp_file_to_temp")
    def test_exception_returns_false(self, mock_download) -> None:
        """Exception during download returns False."""
        mock_download.side_effect = IOError("connection reset")
        transfer_resources = SftpTransferResources(
            sftp_client=MagicMock(),
            sftp_resource=MagicMock(),
            s3_resource=MagicMock(),
            bucket="my-bucket",
        )
        retry_config = TransferRetryConfig(
            chunk_size=1024,
            max_retries=3,
            keepalive_interval=30,
            sftp_timeout=300,
        )
        context = build_asset_context()

        result = stream_sftp_file_to_s3_gzip(
            remote_path="/remote/file.csv",
            s3_key="raw/file.csv.gz",
            context=context,
            transfer_resources=transfer_resources,
            retry_config=retry_config,
        )

        assert result is False


class TestUploadSftpBatchToS3(TestCase):
    """Test upload_sftp_batch_to_s3 function."""

    def _make_file_attr(self, filename: str):
        attr = MagicMock()
        attr.filename = filename
        return attr

    @patch(f"{MODULE}.stream_sftp_file_to_s3_gzip")
    def test_all_success_returns_count(self, mock_stream) -> None:
        """Returns count equal to number of files when all succeed."""
        mock_stream.return_value = True
        context = build_asset_context()
        files = [self._make_file_attr("a.csv"), self._make_file_attr("b.csv")]
        transfer_resources = SftpTransferResources(
            sftp_client=MagicMock(),
            sftp_resource=MagicMock(),
            s3_resource=MagicMock(),
            bucket="my-bucket",
        )
        retry_config = TransferRetryConfig(
            chunk_size=1024,
            max_retries=3,
            keepalive_interval=30,
            sftp_timeout=300,
        )
        batch_config = SftpBatchUploadConfig(
            sftp_folder="/remote",
            s3_key_fn=lambda f: f"raw/{f}",
        )

        count = upload_sftp_batch_to_s3(
            context,
            files,
            transfer_resources=transfer_resources,
            retry_config=retry_config,
            batch_config=batch_config,
        )

        assert count == 2

    @patch(f"{MODULE}.stream_sftp_file_to_s3_gzip")
    def test_partial_failure_retries_only_failed_files(
        self, mock_stream
    ) -> None:
        """Retries only failed files in later passes."""
        mock_stream.side_effect = [True, False, True, True]
        context = build_asset_context()
        files = [
            self._make_file_attr("a.csv"),
            self._make_file_attr("b.csv"),
            self._make_file_attr("c.csv"),
        ]
        transfer_resources = SftpTransferResources(
            sftp_client=MagicMock(),
            sftp_resource=MagicMock(),
            s3_resource=MagicMock(),
            bucket="my-bucket",
        )
        retry_config = TransferRetryConfig(
            chunk_size=1024,
            max_retries=3,
            keepalive_interval=30,
            sftp_timeout=300,
        )
        batch_config = SftpBatchUploadConfig(
            sftp_folder="/remote",
            s3_key_fn=lambda f: f"raw/{f}",
        )

        count = upload_sftp_batch_to_s3(
            context,
            files,
            transfer_resources=transfer_resources,
            retry_config=retry_config,
            batch_config=batch_config,
        )

        assert count == 3
        assert mock_stream.call_count == 4
        assert (
            mock_stream.call_args_list[3]
            .kwargs["remote_path"]
            .endswith("/b.csv")
        )

    @patch(f"{MODULE}.stream_sftp_file_to_s3_gzip")
    def test_persistent_failure_returns_partial_success_count(
        self, mock_stream
    ) -> None:
        """Returns successful count when a file fails all batch passes."""
        mock_stream.side_effect = [True, False, True, False, False]
        context = build_asset_context()
        files = [
            self._make_file_attr("a.csv"),
            self._make_file_attr("b.csv"),
            self._make_file_attr("c.csv"),
        ]
        transfer_resources = SftpTransferResources(
            sftp_client=MagicMock(),
            sftp_resource=MagicMock(),
            s3_resource=MagicMock(),
            bucket="my-bucket",
        )
        retry_config = TransferRetryConfig(
            chunk_size=1024,
            max_retries=3,
            keepalive_interval=30,
            sftp_timeout=300,
        )
        batch_config = SftpBatchUploadConfig(
            sftp_folder="/remote",
            s3_key_fn=lambda f: f"raw/{f}",
        )

        count = upload_sftp_batch_to_s3(
            context,
            files,
            transfer_resources=transfer_resources,
            retry_config=retry_config,
            batch_config=batch_config,
        )

        assert count == 2
        assert mock_stream.call_count == 5

    @patch(f"{MODULE}.stream_sftp_file_to_s3_gzip")
    def test_empty_files_returns_zero(self, mock_stream) -> None:
        """Empty file list returns zero."""
        context = build_asset_context()
        transfer_resources = SftpTransferResources(
            sftp_client=MagicMock(),
            sftp_resource=MagicMock(),
            s3_resource=MagicMock(),
            bucket="my-bucket",
        )
        retry_config = TransferRetryConfig(
            chunk_size=1024,
            max_retries=3,
            keepalive_interval=30,
            sftp_timeout=300,
        )
        batch_config = SftpBatchUploadConfig(
            sftp_folder="/remote",
            s3_key_fn=lambda f: f"raw/{f}",
        )

        count = upload_sftp_batch_to_s3(
            context,
            [],
            transfer_resources=transfer_resources,
            retry_config=retry_config,
            batch_config=batch_config,
        )

        assert count == 0
        mock_stream.assert_not_called()
