"""Unit tests for FPO weekly full-refresh asset."""

from unittest.mock import MagicMock, patch

import pytest

from dagster import build_asset_context
from sharkninja.apac_supply_chain.assets.fpo_weekly import (
    _copy_into_table_with_filename_weekly,
    _create_or_replace_table_weekly,
    _get_all_s3_files_weekly,
    _load_data_to_table_weekly,
    _setup_snowflake_objects_weekly,
    fpo_weekly_s3_to_snowflake,
)
from sharkninja.apac_supply_chain.constants import FPO_WEEKLY_EXPECTED_COLUMNS


class TestGetAllS3Files:
    """Test weekly S3 file discovery."""

    def test_get_all_s3_files_filters_and_sorts(self) -> None:
        """Test weekly load scans and filters CSV files."""
        s3_resource = MagicMock()
        s3_client = MagicMock()
        paginator = MagicMock()

        s3_resource.get_client.return_value = s3_client
        s3_client.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {
                "Contents": [
                    {
                        "Key": "apac_supply_chain/fpo/weekly_file/2026-02/2026-03-17/b.csv",
                        "LastModified": 2,
                    },
                    {
                        "Key": "apac_supply_chain/fpo/weekly_file/2026-01/2026-03-17/a.csv",
                        "LastModified": 1,
                    },
                    {
                        "Key": "apac_supply_chain/fpo/weekly_file/2026-01/2026-03-17/bad+file.csv",
                        "LastModified": 3,
                    },
                    {
                        "Key": "apac_supply_chain/fpo/weekly_file/2026-01/2026-03-10/old_run.csv",
                        "LastModified": 4,
                    },
                ]
            }
        ]

        context = MagicMock()
        result = _get_all_s3_files_weekly(
            s3_resource,
            context,
            "2026-03-17",
        )

        assert result == [
            ("2026-02/2026-03-17/b.csv", 2),
            ("2026-01/2026-03-17/a.csv", 1),
        ]

    def test_get_all_s3_files_skips_non_csv_and_empty_pages(self) -> None:
        """Test weekly load ignores non-CSV objects and empty pages."""
        s3_resource = MagicMock()
        s3_client = MagicMock()
        paginator = MagicMock()

        s3_resource.get_client.return_value = s3_client
        s3_client.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {
                "Contents": [
                    {
                        "Key": "apac_supply_chain/fpo/weekly_file/2026-03/2026-03-17/a.txt"
                    }
                ]
            },
            {},
        ]

        context = MagicMock()

        result = _get_all_s3_files_weekly(
            s3_resource,
            context,
            "2026-03-17",
        )

        assert not result


class TestCreateOrReplaceTable:
    """Test weekly table rebuild behavior."""

    def test_create_or_replace_table_with_columns(self) -> None:
        """Test table is rebuilt using CREATE OR REPLACE TABLE."""
        context = MagicMock()
        connection = MagicMock()
        cursor = MagicMock()
        connection.cursor.return_value = cursor

        _create_or_replace_table_weekly(
            context, connection, "fpo_daily_records", ["item", "file_name"]
        )

        executed_sql = cursor.execute.call_args[0][0]
        assert "CREATE OR REPLACE TABLE fpo_daily_records" in executed_sql
        cursor.close.assert_called_once()


class TestCopyIntoTableWeekly:
    """Test weekly Snowflake COPY behavior."""

    def test_copy_into_table_with_filename_executes_expected_sql(self) -> None:
        """Test weekly load builds a COPY INTO statement with file metadata."""
        context = MagicMock()
        connection = MagicMock()
        cursor = MagicMock()
        connection.cursor.return_value = cursor
        cursor.fetchall.return_value = [("loaded", 10)]

        _copy_into_table_with_filename_weekly(
            context,
            connection,
            "fpo_daily_records",
            "@stage/2026-01/file1.csv",
            "weekly_format",
            "file1.csv",
        )

        executed_sql = cursor.execute.call_args[0][0]
        assert "COPY INTO FPO_DAILY_RECORDS" in executed_sql
        assert "'file1.csv'" in executed_sql
        assert "FORMAT_NAME = 'weekly_format'" in executed_sql
        cursor.close.assert_called_once()

    def test_copy_into_table_with_filename_closes_cursor_on_error(
        self,
    ) -> None:
        """Test weekly load closes the cursor even if Snowflake copy fails."""
        context = MagicMock()
        connection = MagicMock()
        cursor = MagicMock()
        connection.cursor.return_value = cursor
        cursor.execute.side_effect = RuntimeError("copy failed")

        with pytest.raises(RuntimeError, match="copy failed"):
            _copy_into_table_with_filename_weekly(
                context,
                connection,
                "fpo_daily_records",
                "@stage/2026-01/file1.csv",
                "weekly_format",
                "file1.csv",
            )

        cursor.close.assert_called_once()


class TestSetupSnowflakeObjectsWeekly:
    """Test weekly Snowflake setup behavior."""

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly.create_file_formats"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly.create_stage_in_snowflake"
    )
    def test_setup_snowflake_objects_weekly_success(
        self,
        mock_create_stage: MagicMock,
        mock_create_file_formats: MagicMock,
    ) -> None:
        """Test weekly Snowflake setup succeeds when both helpers succeed."""
        context = MagicMock()

        result = _setup_snowflake_objects_weekly(
            MagicMock(), MagicMock(), context
        )

        assert result is True
        mock_create_stage.assert_called_once()
        mock_create_file_formats.assert_called_once()

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly.create_stage_in_snowflake"
    )
    def test_setup_snowflake_objects_weekly_failure(
        self,
        mock_create_stage: MagicMock,
    ) -> None:
        """Test weekly Snowflake setup logs and returns False on failure."""
        context = MagicMock()
        mock_create_stage.side_effect = RuntimeError("setup failed")

        result = _setup_snowflake_objects_weekly(
            MagicMock(), MagicMock(), context
        )

        assert result is False
        context.log.error.assert_called_once()


class TestLoadAllDataToTableFullRefresh:
    """Test weekly full-refresh load behavior."""

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly._create_or_replace_table_weekly"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly._copy_into_table_with_filename_weekly"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly._get_all_s3_files_weekly"
    )
    def test_load_all_data_to_table_full_refresh_success(
        self,
        mock_get_all_s3_files: MagicMock,
        mock_copy_into: MagicMock,
        mock_create_table: MagicMock,
    ) -> None:
        """Test weekly load recreates table and loads all files."""
        context = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()
        mock_get_all_s3_files.return_value = [
            ("2026-01/2026-03-17/file1.csv", 1),
            ("2026-02/2026-03-17/file2.csv", 2),
        ]

        with patch(
            "sharkninja.apac_supply_chain.assets.fpo_weekly._get_current_date_folder_weekly",
            return_value="2026-03-17",
        ):
            result = _load_data_to_table_weekly(
                context, connection, s3_resource
            )

        mock_get_all_s3_files.assert_called_once_with(
            s3_resource,
            context,
            "2026-03-17",
        )

        assert result is True
        mock_create_table.assert_called_once_with(
            context,
            connection,
            "fpo_weekly_records",
            FPO_WEEKLY_EXPECTED_COLUMNS,
        )
        assert mock_copy_into.call_count == 2
        mock_copy_into.assert_any_call(
            context,
            connection,
            "fpo_weekly_records",
            "@fpo_weekly_stage/2026-01/2026-03-17/file1.csv",
            "apac_supply_chain_file_format_skip_header",
            "file1.csv",
        )

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly._get_all_s3_files_weekly"
    )
    def test_load_all_data_to_table_weekly_no_files(
        self, mock_get_all_s3_files: MagicMock
    ) -> None:
        """Test weekly load exits cleanly when no files exist."""
        context = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()
        mock_get_all_s3_files.return_value = []

        with patch(
            "sharkninja.apac_supply_chain.assets.fpo_weekly._get_current_date_folder_weekly",
            return_value="2026-03-17",
        ):
            result = _load_data_to_table_weekly(
                context, connection, s3_resource
            )

        assert result is False

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly._get_all_s3_files_weekly"
    )
    def test_load_all_data_to_table_weekly_handles_exception(
        self, mock_get_all_s3_files: MagicMock
    ) -> None:
        """Test weekly load logs and returns False when loading fails."""
        context = MagicMock()
        connection = MagicMock()
        s3_resource = MagicMock()
        mock_get_all_s3_files.side_effect = RuntimeError("load failed")

        with patch(
            "sharkninja.apac_supply_chain.assets.fpo_weekly._get_current_date_folder_weekly",
            return_value="2026-03-17",
        ):
            result = _load_data_to_table_weekly(
                context, connection, s3_resource
            )

        assert result is False
        context.log.error.assert_called_once()

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly._load_data_to_table_weekly"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly._setup_snowflake_objects_weekly"
    )
    def test_fpo_weekly_s3_to_snowflake_success(
        self,
        mock_setup_snowflake_objects: MagicMock,
        mock_load_all_data: MagicMock,
    ) -> None:
        """Test weekly asset full-refresh flow."""
        context = build_asset_context()
        s3_resource = MagicMock()
        snowflake = MagicMock()
        connection = MagicMock()
        snowflake.get_connection.return_value.__enter__.return_value = (
            connection
        )
        mock_setup_snowflake_objects.return_value = True
        mock_load_all_data.return_value = True

        fpo_weekly_s3_to_snowflake(context, s3_resource, snowflake)

        mock_setup_snowflake_objects.assert_called_once()
        mock_load_all_data.assert_called_once_with(
            context, connection, s3_resource
        )

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly._setup_snowflake_objects_weekly"
    )
    def test_fpo_weekly_s3_to_snowflake_setup_failure(
        self,
        mock_setup_snowflake_objects: MagicMock,
    ) -> None:
        """Test weekly asset raises when Snowflake setup fails."""
        context = build_asset_context()
        s3_resource = MagicMock()
        snowflake = MagicMock()
        connection = MagicMock()
        snowflake.get_connection.return_value.__enter__.return_value = (
            connection
        )
        mock_setup_snowflake_objects.return_value = False

        with pytest.raises(
            RuntimeError, match="Failed to setup Snowflake objects"
        ):
            fpo_weekly_s3_to_snowflake(context, s3_resource, snowflake)

    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly._load_data_to_table_weekly"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.fpo_weekly._setup_snowflake_objects_weekly"
    )
    def test_fpo_weekly_s3_to_snowflake_load_failure(
        self,
        mock_setup_snowflake_objects: MagicMock,
        mock_load_all_data: MagicMock,
    ) -> None:
        """Test weekly asset raises when the data load fails."""
        context = build_asset_context()
        s3_resource = MagicMock()
        snowflake = MagicMock()
        connection = MagicMock()
        snowflake.get_connection.return_value.__enter__.return_value = (
            connection
        )
        mock_setup_snowflake_objects.return_value = True
        mock_load_all_data.return_value = False

        with pytest.raises(RuntimeError, match="Failed to load data"):
            fpo_weekly_s3_to_snowflake(context, s3_resource, snowflake)
