"""Unit tests for po_so asset module (mocked, comprehensive coverage)."""

# pylint: disable=too-many-lines
# Justification: Comprehensive test suite with many test cases for high coverage

import gzip
import io
import os
import tempfile
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

from dagster import AssetExecutionContext, build_asset_context, resource
from sharkninja.apac_supply_chain.assets import po_so
from sharkninja.apac_supply_chain.resources import etl

# pylint: disable=protected-access,too-many-arguments,line-too-long,redefined-outer-name,too-many-positional-arguments,unused-argument,duplicate-code
# Justification: Testing internal functions, complex mocks, long patches, many mock fixtures


@resource
def mock_s3_resource_def(_: Any) -> MagicMock:
    """Mock S3 resource definition."""
    return MagicMock(spec=s3.S3Resource)


@resource
def mock_snowflake_resource_def(_: Any) -> MagicMock:
    """Mock Snowflake resource definition."""
    snowflake_mock = MagicMock(spec=SnowflakeResource)
    snowflake_mock.get_connection.return_value.__enter__.return_value = (
        MagicMock()
    )
    return snowflake_mock


@resource
def mock_sftp_resource_def(_: Any) -> MagicMock:
    """Mock SFTP resource definition."""
    return MagicMock(spec=etl.Resource)


class TestPoSoFileDef:
    """Test suite for _PoSoFileDef class."""

    def test_init_sets_path_and_extension(self) -> None:
        """Test that constructor sets path and extension correctly."""
        path = PurePosixPath("test/path.csv")
        file_def = po_so._PoSoFileDef(path)
        assert file_def.path == path
        assert file_def.extension == "csv"


class TestResumableSFTPReader:
    """Test suite for _ResumableSFTPReader class."""

    @pytest.fixture
    def mock_sftp_client(self) -> MagicMock:
        """Create mock SFTP client."""
        client = MagicMock()
        file_mock = MagicMock()
        file_mock.read.return_value = b"test data"
        client.open.return_value = file_mock
        return client

    @pytest.fixture
    def mock_context(self) -> AssetExecutionContext:
        """Create mock asset execution context."""
        return build_asset_context()

    def test_build_path_candidates(self) -> None:
        """Test building path candidates for reconnect."""
        candidates = po_so._ResumableSFTPReader._build_path_candidates(
            "folder/file.csv"
        )
        assert "folder/file.csv" in candidates
        assert "/folder/file.csv" in candidates
        assert "file.csv" in candidates

    def test_build_path_candidates_with_leading_slash(self) -> None:
        """Test path candidates with leading slash."""
        candidates = po_so._ResumableSFTPReader._build_path_candidates(
            "/folder/file.csv"
        )
        assert "/folder/file.csv" in candidates
        assert "file.csv" in candidates

    @patch.object(po_so, "_po_so_ensure_keepalive")
    def test_reader_initialization(
        self,
        mock_keepalive: MagicMock,
        mock_sftp_client: MagicMock,
        mock_context: AssetExecutionContext,
    ) -> None:
        """Test reader initializes correctly."""
        reader = po_so._ResumableSFTPReader(
            "test.csv", mock_sftp_client, MagicMock(), mock_context
        )
        assert reader.remote_path == "test.csv"
        assert reader._offset == 0
        assert not reader._eof
        mock_keepalive.assert_called()

    @patch.object(po_so, "_po_so_ensure_keepalive")
    def test_reader_read_success(
        self,
        mock_keepalive: MagicMock,
        mock_sftp_client: MagicMock,
        mock_context: AssetExecutionContext,
    ) -> None:
        """Test successful read operation."""
        file_mock = MagicMock()
        file_mock.read.return_value = b"test"
        mock_sftp_client.open.return_value = file_mock

        reader = po_so._ResumableSFTPReader(
            "test.csv", mock_sftp_client, MagicMock(), mock_context
        )
        data = reader.read(4)
        assert data == b"test"

    @patch.object(po_so, "_po_so_ensure_keepalive")
    def test_reader_read_eof(
        self,
        mock_keepalive: MagicMock,
        mock_sftp_client: MagicMock,
        mock_context: AssetExecutionContext,
    ) -> None:
        """Test read at EOF."""
        file_mock = MagicMock()
        file_mock.read.return_value = b""
        mock_sftp_client.open.return_value = file_mock

        reader = po_so._ResumableSFTPReader(
            "test.csv", mock_sftp_client, MagicMock(), mock_context
        )
        reader._eof = True
        data = reader.read()
        assert data == b""


class TestStreamingGzipReader:
    """Test suite for _StreamingGzipReader class."""

    def test_compress_data(self) -> None:
        """Test gzip compression."""
        upstream = io.BytesIO(b"test data to compress")
        reader = po_so._StreamingGzipReader(upstream, level=6, chunk_size=1024)

        compressed = reader.read()
        assert len(compressed) > 0

        # Verify decompression
        decompressed = gzip.decompress(compressed)
        assert decompressed == b"test data to compress"

    def test_close_upstream(self) -> None:
        """Test closing upstream reader."""
        upstream = MagicMock()
        upstream.read.return_value = b""
        reader = po_so._StreamingGzipReader(upstream)
        reader.close()
        upstream.close.assert_called_once()


class TestPoSoEnsureKeepalive:
    """Test suite for _po_so_ensure_keepalive function."""

    def test_keepalive_success(self) -> None:
        """Test successful keepalive setup."""
        mock_client = MagicMock()
        mock_transport = MagicMock()
        mock_channel = MagicMock()
        mock_channel.get_transport.return_value = mock_transport
        mock_client.get_channel.return_value = mock_channel

        po_so._po_so_ensure_keepalive(mock_client, 30, 300)
        mock_transport.set_keepalive.assert_called_with(30)
        mock_channel.settimeout.assert_called_with(300)

    def test_keepalive_exception_handled(self) -> None:
        """Test keepalive handles exceptions gracefully."""
        mock_client = MagicMock()
        mock_client.get_channel.side_effect = Exception("Connection error")

        # Should not raise
        po_so._po_so_ensure_keepalive(mock_client)


class TestPoSoExtractDateFromFilename:
    """Test suite for _po_so_extract_date_from_filename function."""

    def test_extract_valid_date(self) -> None:
        """Test extracting valid date from filename."""
        month_year, date = po_so._po_so_extract_date_from_filename(
            "PO_SO_20251125.xlsx"
        )
        assert month_year == "2025-11"
        assert date == datetime(2025, 11, 25)

    def test_extract_date_with_prefix(self) -> None:
        """Test date extraction with prefix."""
        month_year, date = po_so._po_so_extract_date_from_filename(
            "file_20250315_data.csv"
        )
        assert month_year == "2025-03"
        assert date == datetime(2025, 3, 15)

    def test_invalid_full_date_does_not_fallback_to_month(self) -> None:
        """Test malformed full dates do not fall back to a valid month."""
        month_year, date = po_so._po_so_extract_date_from_filename(
            "PO_SO_2025-02-30.csv"
        )
        assert month_year == "unknown"
        assert date == datetime.min

    def test_invalid_date_returns_unknown(self) -> None:
        """Test invalid date returns unknown."""
        month_year, date = po_so._po_so_extract_date_from_filename(
            "no_date_here.csv"
        )
        assert month_year == "unknown"
        assert date == datetime.min

    def test_invalid_date_values(self) -> None:
        """Test invalid date values return unknown."""
        month_year, date = po_so._po_so_extract_date_from_filename(
            "file_20251335.csv"
        )
        assert month_year == "unknown"
        assert date == datetime.min

    def test_extract_date_from_date_range_filename(self) -> None:
        """Test date extraction when filename contains a date range."""
        month_year, date = po_so._po_so_extract_date_from_filename(
            "PO&SO+Summary+Report_2025-01-01_to_2025-12-31.xlsx"
        )
        assert month_year == "2025-12"
        assert date == datetime(2025, 12, 31)

        month_year, date = po_so._po_so_extract_date_from_filename(
            "PO&SO+Summary+Report_2026-01-01_to_2026-04-30.xlsx"
        )
        assert month_year == "2026-04"
        assert date == datetime(2026, 4, 30)

    def test_extract_date_with_underscore_and_compact_inputs(self) -> None:
        """Test compact and underscore-delimited date formats."""
        month_year, date = po_so._po_so_extract_date_from_filename(
            "PO_SO_20251114.xlsx"
        )
        assert month_year == "2025-11"
        assert date == datetime(2025, 11, 14)

        month_year, date = po_so._po_so_extract_date_from_filename(
            "PO_SO_2025_11_14.xlsx"
        )
        assert month_year == "2025-11"
        assert date == datetime(2025, 11, 14)


class TestPoSoGetProcessedFilesFromS3:
    """Test suite for _po_so_get_processed_files_from_s3 function."""

    def test_get_processed_files_success(self) -> None:
        """Test successful retrieval of processed files."""
        mock_s3_resource = MagicMock()
        mock_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_client

        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [
            {
                "Contents": [
                    {"Key": "path/2025-11/file1.csv"},
                    {"Key": "path/2025-11/file2.csv"},
                    {"Key": "path/2025-11/file+invalid.csv"},
                ]
            }
        ]

        context = build_asset_context()
        result = po_so._po_so_get_processed_files_from_s3(
            mock_s3_resource, context
        )

        assert "file1.csv" in result
        assert "file2.csv" in result
        assert "file+invalid.csv" not in result

    def test_get_processed_files_exception_handled(self) -> None:
        """Test exception handling during file retrieval."""
        mock_s3_resource = MagicMock()
        mock_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_client
        mock_client.get_paginator.side_effect = Exception("S3 error")

        context = build_asset_context()
        result = po_so._po_so_get_processed_files_from_s3(
            mock_s3_resource, context
        )
        assert result == set()


class TestPoSoGetSftpFiles:
    """Test suite for _po_so_get_sftp_files function."""

    def test_get_sftp_files_success(self) -> None:
        """Test successful SFTP file listing."""
        mock_client = MagicMock()
        mock_attr1 = MagicMock()
        mock_attr1.filename = "file1.csv"
        mock_attr1.st_mtime = 1000
        mock_attr2 = MagicMock()
        mock_attr2.filename = "file2.xlsx"
        mock_attr2.st_mtime = 2000

        mock_client.listdir_attr.return_value = [mock_attr1, mock_attr2]

        context = build_asset_context()
        result = po_so._po_so_get_sftp_files(context, mock_client)

        assert len(result) == 2
        mock_client.chdir.assert_called()

    def test_get_sftp_files_with_hidden_files(self) -> None:
        """Test filtering of hidden files."""
        mock_client = MagicMock()
        mock_attr1 = MagicMock()
        mock_attr1.filename = "file1.csv"
        mock_attr2 = MagicMock()
        mock_attr2.filename = ".hidden"

        mock_client.listdir_attr.return_value = [mock_attr1, mock_attr2]

        context = build_asset_context()
        result = po_so._po_so_get_sftp_files(context, mock_client)

        assert len(result) == 1
        assert result[0].filename == "file1.csv"

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", True)
    def test_get_sftp_files_latest_only(self) -> None:
        """Test getting latest file only."""
        mock_client = MagicMock()
        mock_attr1 = MagicMock()
        mock_attr1.filename = "old.csv"
        mock_attr1.st_mtime = 1000
        mock_attr2 = MagicMock()
        mock_attr2.filename = "new.csv"
        mock_attr2.st_mtime = 2000

        mock_client.listdir_attr.return_value = [mock_attr1, mock_attr2]

        context = build_asset_context()
        result = po_so._po_so_get_sftp_files(context, mock_client)

        assert len(result) == 1
        assert result[0].filename == "new.csv"


class TestPoSoFilterFiles:
    """Test suite for _po_so_filter_files function."""

    @patch.object(po_so, "PO_SO_EXCLUDED_FILES", ["excluded.csv"])
    @patch.object(po_so, "_PO_SO_START_DATE", datetime(2025, 1, 1))
    def test_filter_files_all_criteria(self) -> None:
        """Test filtering with all criteria."""
        mock_file1 = MagicMock()
        mock_file1.filename = "PO_SO_20251115.csv"
        mock_file2 = MagicMock()
        mock_file2.filename = "excluded.csv"
        mock_file3 = MagicMock()
        mock_file3.filename = "PO_SO_20241201.csv"

        processed = {"PO_SO_20251115.csv"}
        context = build_asset_context()

        result = po_so._po_so_filter_files(
            [mock_file1, mock_file2, mock_file3], processed, context
        )

        assert len(result) == 0  # All filtered

    @patch.object(po_so, "PO_SO_EXCLUDED_FILES", [])
    @patch.object(po_so, "_PO_SO_START_DATE", datetime(2025, 1, 1))
    def test_filter_files_passes_valid(self) -> None:
        """Test valid files pass through."""
        mock_file = MagicMock()
        mock_file.filename = "PO_SO_20251115.csv"

        processed: set = set()
        context = build_asset_context()

        result = po_so._po_so_filter_files([mock_file], processed, context)
        assert len(result) == 1


class TestPoSoParseFile:
    """Test suite for _po_so_parse_file function."""

    def test_parse_csv_file(self) -> None:
        """Test parsing CSV file."""
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".csv", delete=False
        ) as f:
            f.write("col1,col2\n1,2\n3,4\n")
            temp_path = f.name

        try:
            context = build_asset_context()
            df = po_so._po_so_parse_file(temp_path, "test.csv", context)
            assert len(df) == 2
            assert list(df.columns) == ["col1", "col2"]
        finally:
            os.unlink(temp_path)

    @patch("pandas.read_excel")
    def test_parse_excel_file(self, mock_read_excel: MagicMock) -> None:
        """Test parsing Excel file."""
        mock_df = pd.DataFrame({"A": [1, 2], "B": [3, 4]})
        mock_read_excel.return_value = mock_df

        context = build_asset_context()
        df = po_so._po_so_parse_file("test.xlsx", "test.xlsx", context)
        assert len(df) == 2

    def test_parse_unsupported_file(self) -> None:
        """Test unsupported file type."""
        context = build_asset_context()
        df = po_so._po_so_parse_file("test.txt", "test.txt", context)
        assert df.empty

    def test_parse_file_error(self) -> None:
        """Test parse error handling."""
        context = build_asset_context()
        df = po_so._po_so_parse_file(
            "nonexistent.csv", "nonexistent.csv", context
        )
        assert df.empty


class TestPoSoBuildS3Path:
    """Test suite for _po_so_build_s3_path function."""

    @patch.object(po_so, "PO_SO_S3_BASE_PATH", "base/path")
    def test_build_s3_path_csv(self) -> None:
        """Test building S3 path for CSV."""
        result = po_so._po_so_build_s3_path("file.csv", "2025-11")
        assert result == "base/path/2025-11/file.csv"

    @patch.object(po_so, "PO_SO_S3_BASE_PATH", "base/path")
    def test_build_s3_path_excel(self) -> None:
        """Test building S3 path converts to CSV."""
        result = po_so._po_so_build_s3_path("file.xlsx", "2025-11")
        assert result == "base/path/2025-11/file.csv"


class TestPoSoUploadCsvToS3:
    """Test suite for _po_so_upload_csv_to_s3 function."""

    @patch("sharkninja.apac_supply_chain.assets.po_so.upload_to_s3")
    def test_upload_success(self, mock_upload: MagicMock) -> None:
        """Test successful upload."""
        mock_s3_resource = MagicMock()
        csv_bytes = io.BytesIO(b"col1,col2\n1,2\n")
        context = build_asset_context()

        result = po_so._po_so_upload_csv_to_s3(
            mock_s3_resource, "path/file.csv", csv_bytes, context
        )

        assert result is True
        mock_upload.assert_called_once()

    @patch("sharkninja.apac_supply_chain.assets.po_so.upload_to_s3")
    def test_upload_failure(self, mock_upload: MagicMock) -> None:
        """Test upload failure."""
        mock_upload.side_effect = Exception("Upload error")
        mock_s3_resource = MagicMock()
        csv_bytes = io.BytesIO(b"data")
        context = build_asset_context()

        result = po_so._po_so_upload_csv_to_s3(
            mock_s3_resource, "path/file.csv", csv_bytes, context
        )

        assert result is False


class TestPoSoGetAllS3Files:
    """Test suite for _po_so_get_all_s3_files function."""

    @patch.object(po_so, "PO_SO_S3_BASE_PATH", "base/path")
    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_get_all_s3_files_success(self) -> None:
        """Test successful S3 file listing."""
        mock_s3_resource = MagicMock()
        mock_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_client

        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [
            {
                "Contents": [
                    {
                        "Key": "base/path/2025-11/file1.csv",
                        "LastModified": datetime(2025, 11, 1),
                    }
                ]
            },
            {
                "Contents": [
                    {
                        "Key": "base/path/2025-12/file2.csv",
                        "LastModified": datetime(2025, 12, 2),
                    }
                ]
            },
        ]

        context = build_asset_context()
        result = po_so._po_so_get_all_s3_files(mock_s3_resource, context)

        assert len(result) == 2
        assert result[0][0] == "2025-11/file1.csv"
        assert result[1][0] == "2025-12/file2.csv"
        mock_paginator.paginate.assert_called_once_with(
            Bucket="test-bucket", Prefix="base/path"
        )

    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_get_all_s3_files_empty(self) -> None:
        """Test empty S3 response."""
        mock_s3_resource = MagicMock()
        mock_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_client
        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [{}]

        context = build_asset_context()
        result = po_so._po_so_get_all_s3_files(mock_s3_resource, context)

        assert len(result) == 0


class TestPoSoFilterRawFiles:
    """Test suite for _po_so_filter_raw_files function."""

    @patch.object(po_so, "PO_SO_EXCLUDED_FILES", ["excluded.csv"])
    @patch.object(po_so, "_PO_SO_START_DATE", datetime(2025, 1, 1))
    def test_filter_raw_files(self) -> None:
        """Test filtering raw files."""
        mock_file1 = MagicMock()
        mock_file1.filename = "PO_SO_20251115.csv"
        mock_file2 = MagicMock()
        mock_file2.filename = "excluded.csv"
        mock_file3 = MagicMock()
        mock_file3.filename = "PO_SO_20241201.csv"

        uploaded = {"PO_SO_20251115.csv.gz"}

        result, skipped = po_so._po_so_filter_raw_files(
            [mock_file1, mock_file2, mock_file3], uploaded
        )

        assert len(result) == 0
        assert skipped["uploaded"] == 1
        assert skipped["excluded"] == 1
        assert skipped["date"] == 1


class TestPoSoStreamToS3Raw:
    """Test suite for _po_so_stream_to_s3_raw function."""

    @patch.object(po_so, "BUCKET", "test-bucket")
    @patch.object(po_so, "_ResumableSFTPReader")
    @patch.object(po_so, "_StreamingGzipReader")
    def test_stream_to_s3_success(
        self,
        mock_gzip_reader: MagicMock,
        mock_sftp_reader: MagicMock,
    ) -> None:
        """Test successful streaming to S3."""
        mock_s3_resource = MagicMock()
        mock_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_client

        mock_reader_instance = MagicMock()
        mock_sftp_reader.return_value = mock_reader_instance
        mock_gzip_instance = MagicMock()
        mock_gzip_reader.return_value = mock_gzip_instance

        context = build_asset_context()
        result = po_so._po_so_stream_to_s3_raw(
            "remote/path.csv",
            "s3/key.csv.gz",
            MagicMock(),
            MagicMock(),
            mock_s3_resource,
            context=context,
        )

        assert result is True
        mock_client.upload_fileobj.assert_called_once()
        mock_reader_instance.close.assert_called_once()


class TestPoSoParseFileFromBytes:
    """Test suite for _po_so_parse_file_from_bytes function."""

    def test_parse_csv_from_bytes(self) -> None:
        """Test parsing CSV from bytes."""
        csv_data = b"col1,col2\n1,2\n3,4\n"
        context = build_asset_context()

        df = po_so._po_so_parse_file_from_bytes(csv_data, "test.csv", context)

        assert len(df) == 2
        assert list(df.columns) == ["col1", "col2"]


class TestPoSoAssets:
    """Test suite for po_so asset functions."""

    @patch.object(po_so, "load_dotenv")
    @patch.object(po_so, "_po_so_ensure_keepalive")
    @patch.object(po_so, "_po_so_get_sftp_files")
    @patch.object(po_so, "_po_so_filter_raw_files")
    @patch.object(po_so, "_po_so_stream_to_s3_raw")
    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    def test_po_so_sftp_to_s3_raw_no_files(
        self,
        mock_stream: MagicMock,
        mock_filter: MagicMock,
        mock_get_files: MagicMock,
        mock_keepalive: MagicMock,
        mock_load_env: MagicMock,
    ) -> None:
        """Test SFTP to S3 raw with no files."""
        mock_get_files.return_value = []

        context = build_asset_context()
        mock_s3 = MagicMock()
        mock_sftp = MagicMock()

        po_so.po_so_sftp_to_s3_raw(context, mock_s3, mock_sftp)
        mock_stream.assert_not_called()

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "_PO_SO_START_DATE", datetime(2025, 1, 1))
    @patch.object(po_so, "create_file_formats")
    @patch.object(po_so, "create_stage_in_snowflake")
    @patch.object(po_so, "set_database_and_schema")
    @patch.object(po_so, "copy_into_table")
    @patch.object(po_so, "create_table_with_columns")
    @patch.object(po_so, "get_loaded_files_from_snowflake")
    @patch.object(po_so, "infer_columns_from_s3")
    @patch.object(po_so, "_po_so_get_all_s3_files")
    @patch.object(po_so, "BUCKET", "test-bucket")
    @patch.object(po_so, "load_dotenv")
    def test_po_so_s3_to_snowflake_success(
        self,
        mock_load_env: MagicMock,
        mock_get_files: MagicMock,
        mock_infer: MagicMock,
        mock_loaded: MagicMock,
        mock_create: MagicMock,
        mock_copy: MagicMock,
        mock_set_db: MagicMock,
        mock_stage: MagicMock,
        mock_file_formats: MagicMock,
    ) -> None:
        """Test S3 to Snowflake loading."""
        # Return file with date after _PO_SO_START_DATE (2025-01-01) and valid path format
        mock_get_files.return_value = [
            ("2025-11/PO_SO_20251115.csv", datetime(2025, 11, 15))
        ]
        mock_infer.return_value = ["col1", "col2"]
        # Return empty set so file is not in loaded_files
        mock_loaded.return_value = set()

        context = build_asset_context()
        mock_s3 = MagicMock()
        mock_snowflake = MagicMock()
        mock_conn = MagicMock()
        mock_snowflake.get_connection.return_value.__enter__.return_value = (
            mock_conn
        )

        po_so.po_so_s3_to_snowflake(context, mock_s3, mock_snowflake)

        # Verify table creation and copy were called
        mock_create.assert_called_once()
        mock_copy.assert_called_once()

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "_po_so_upload_csv_to_s3")
    @patch.object(po_so, "clean_dataframe")
    @patch.object(po_so, "_po_so_parse_file_from_bytes")
    @patch.object(po_so, "_po_so_get_processed_files_from_s3")
    @patch.object(po_so, "PO_SO_S3_BASE_PATH", "processed/path")
    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_po_so_raw_to_processed_success(
        self,
        mock_processed: MagicMock,
        mock_parse: MagicMock,
        mock_clean: MagicMock,
        mock_upload: MagicMock,
    ) -> None:
        """Test raw to processed conversion."""
        # Return empty set so file is not in processed_files
        mock_processed.return_value = set()

        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client

        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        # Raw file must have month_year/filename.gz format for path.split("/")[-2] to work
        mock_paginator.paginate.return_value = [
            {
                "Contents": [
                    {"Key": "processed/path/2025-11/PO_SO_20251115.csv.gz"}
                ]
            }
        ]

        # Mock get_object to return a properly formatted response with gzipped body
        compressed_data = gzip.compress(b"col1,col2\n1,2\n")
        mock_obj = {"Body": io.BytesIO(compressed_data)}
        mock_client.get_object.return_value = mock_obj

        mock_df = pd.DataFrame({"col1": [1], "col2": [2]})
        mock_parse.return_value = mock_df
        mock_clean.return_value = mock_df
        mock_upload.return_value = True

        context = build_asset_context()
        po_so.po_so_raw_to_processed(context, mock_s3)

        # Verify upload was called
        mock_upload.assert_called()


class TestResumableSFTPReaderAdvanced:
    """Advanced test suite for _ResumableSFTPReader error handling."""

    @patch.object(po_so, "_po_so_ensure_keepalive")
    def test_reader_reconnect_on_read_error(
        self, mock_keepalive: MagicMock
    ) -> None:
        """Test reader reconnects on read error."""
        mock_sftp_client = MagicMock()
        mock_sftp_resource = MagicMock()

        file_mock = MagicMock()
        # First read fails, second succeeds after reconnect
        file_mock.read.side_effect = [Exception("Read error"), b"recovered"]
        mock_sftp_client.open.return_value = file_mock

        # Mock reconnect
        new_client = MagicMock()
        new_file = MagicMock()
        new_file.read.return_value = b"recovered"
        new_client.open.return_value = new_file
        mock_sftp_resource.get_client.return_value = new_client

        context = build_asset_context()
        reader = po_so._ResumableSFTPReader(
            "test.csv", mock_sftp_client, mock_sftp_resource, context
        )

        # Trigger read error and recovery
        data = reader.read(8)
        assert b"recovered" in data

    @patch.object(po_so, "_po_so_ensure_keepalive")
    def test_reader_open_failure_raises(
        self, mock_keepalive: MagicMock
    ) -> None:
        """Test reader raises when all open attempts fail."""
        mock_sftp_client = MagicMock()
        mock_sftp_client.open.side_effect = IOError("Cannot open")

        context = build_asset_context()
        with pytest.raises((IOError, Exception)):
            po_so._ResumableSFTPReader(
                "test.csv", mock_sftp_client, MagicMock(), context
            )

    @patch.object(po_so, "_po_so_ensure_keepalive")
    def test_reader_close_with_file(self, mock_keepalive: MagicMock) -> None:
        """Test reader close method."""
        mock_sftp_client = MagicMock()
        file_mock = MagicMock()
        mock_sftp_client.open.return_value = file_mock

        context = build_asset_context()
        reader = po_so._ResumableSFTPReader(
            "test.csv", mock_sftp_client, MagicMock(), context
        )

        reader.close()
        file_mock.close.assert_called()

    @patch.object(po_so, "_po_so_ensure_keepalive")
    def test_reader_with_offset(self, mock_keepalive: MagicMock) -> None:
        """Test reader seeks to offset after reconnect."""
        mock_sftp_client = MagicMock()
        file_mock = MagicMock()
        file_mock.read.return_value = b"data"
        mock_sftp_client.open.return_value = file_mock

        context = build_asset_context()
        reader = po_so._ResumableSFTPReader(
            "test.csv", mock_sftp_client, MagicMock(), context
        )

        # Simulate offset
        reader._offset = 100
        reader._open()

        file_mock.seek.assert_called_with(100)


class TestStreamingGzipReaderAdvanced:
    """Advanced test suite for _StreamingGzipReader."""

    def test_read_multiple_chunks(self) -> None:
        """Test reading data in multiple chunks."""
        data = b"x" * 10000
        upstream = io.BytesIO(data)
        reader = po_so._StreamingGzipReader(upstream, chunk_size=1024)

        result = reader.read()
        assert len(result) > 0

        decompressed = gzip.decompress(result)
        assert decompressed == data

    def test_read_with_size_limit(self) -> None:
        """Test reading with size limit."""
        upstream = io.BytesIO(b"test data")
        reader = po_so._StreamingGzipReader(upstream)

        chunk = reader.read(10)
        assert len(chunk) <= 10


class TestPoSoSftpToS3Advanced:
    """Advanced tests for po_so_sftp_to_s3_raw asset."""

    @patch.object(po_so, "load_dotenv")
    @patch.object(po_so, "_po_so_stream_to_s3_raw")
    @patch.object(po_so, "_po_so_filter_raw_files")
    @patch.object(po_so, "_po_so_get_sftp_files")
    @patch.object(po_so, "_po_so_ensure_keepalive")
    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_sftp_to_s3_with_upload_success(
        self,
        mock_keepalive: MagicMock,
        mock_get_files: MagicMock,
        mock_filter: MagicMock,
        mock_stream: MagicMock,
        mock_load_env: MagicMock,
    ) -> None:
        """Test SFTP to S3 with successful uploads."""
        mock_file = MagicMock()
        mock_file.filename = "PO_SO_20251115.csv"
        mock_file.st_mtime = 1000

        mock_get_files.return_value = [mock_file]
        mock_filter.return_value = (
            [mock_file],
            {"uploaded": 0, "date": 0, "excluded": 0},
        )
        mock_stream.return_value = True

        # Mock S3 client for checking existing files
        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client
        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [{"Contents": []}]

        mock_sftp = MagicMock()
        mock_sftp_client = MagicMock()
        mock_sftp.get_client.return_value = mock_sftp_client

        context = build_asset_context()
        po_so.po_so_sftp_to_s3_raw(context, mock_s3, mock_sftp)

        mock_stream.assert_called_once()

    @patch.object(po_so, "load_dotenv")
    @patch.object(po_so, "_po_so_stream_to_s3_raw")
    @patch.object(po_so, "_po_so_filter_raw_files")
    @patch.object(po_so, "_po_so_get_sftp_files")
    @patch.object(po_so, "_po_so_ensure_keepalive")
    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_sftp_to_s3_partial_failure_raises(
        self,
        mock_keepalive: MagicMock,
        mock_get_files: MagicMock,
        mock_filter: MagicMock,
        mock_stream: MagicMock,
        mock_load_env: MagicMock,
    ) -> None:
        """Test SFTP to S3 raises error on partial failures."""
        mock_file1 = MagicMock()
        mock_file1.filename = "file1.csv"
        mock_file1.st_mtime = 1000
        mock_file2 = MagicMock()
        mock_file2.filename = "file2.csv"
        mock_file2.st_mtime = 2000

        mock_get_files.return_value = [mock_file1, mock_file2]
        mock_filter.return_value = (
            [mock_file1, mock_file2],
            {"uploaded": 0, "date": 0, "excluded": 0},
        )
        # First succeeds, second fails
        mock_stream.side_effect = [True, False]

        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client
        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [{"Contents": []}]

        mock_sftp = MagicMock()
        mock_sftp_client = MagicMock()
        mock_sftp.get_client.return_value = mock_sftp_client

        context = build_asset_context()
        with pytest.raises(RuntimeError):
            po_so.po_so_sftp_to_s3_raw(context, mock_s3, mock_sftp)

    @patch.object(po_so, "load_dotenv")
    @patch.object(po_so, "_po_so_stream_to_s3_raw")
    @patch.object(po_so, "_po_so_filter_raw_files")
    @patch.object(po_so, "_po_so_get_sftp_files")
    @patch.object(po_so, "_po_so_ensure_keepalive")
    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", True)
    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_sftp_to_s3_latest_only(
        self,
        mock_keepalive: MagicMock,
        mock_get_files: MagicMock,
        mock_filter: MagicMock,
        mock_stream: MagicMock,
        mock_load_env: MagicMock,
    ) -> None:
        """Test SFTP to S3 with latest only mode."""
        mock_file1 = MagicMock()
        mock_file1.filename = "old.csv"
        mock_file1.st_mtime = 1000
        mock_file2 = MagicMock()
        mock_file2.filename = "new.csv"
        mock_file2.st_mtime = 2000

        mock_get_files.return_value = [mock_file1, mock_file2]
        mock_filter.return_value = (
            [mock_file1, mock_file2],
            {"uploaded": 0, "date": 0, "excluded": 0},
        )
        mock_stream.return_value = True

        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client
        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [{"Contents": []}]

        mock_sftp = MagicMock()
        mock_sftp_client = MagicMock()
        mock_sftp.get_client.return_value = mock_sftp_client

        context = build_asset_context()
        po_so.po_so_sftp_to_s3_raw(context, mock_s3, mock_sftp)

        # Only one file uploaded (latest)
        assert mock_stream.call_count == 1


class TestPoSoStreamToS3RawAdvanced:
    """Advanced tests for _po_so_stream_to_s3_raw."""

    @patch.object(po_so, "BUCKET", "test-bucket")
    @patch.object(po_so, "_StreamingGzipReader")
    @patch.object(po_so, "_ResumableSFTPReader")
    def test_stream_to_s3_with_exception(
        self,
        mock_sftp_reader: MagicMock,
        mock_gzip_reader: MagicMock,
    ) -> None:
        """Test stream to S3 handles exceptions."""
        mock_s3_resource = MagicMock()
        mock_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_client
        mock_client.upload_fileobj.side_effect = Exception("Upload failed")

        mock_reader = MagicMock()
        mock_sftp_reader.return_value = mock_reader
        mock_gzip_reader.return_value = MagicMock()

        context = build_asset_context()
        result = po_so._po_so_stream_to_s3_raw(
            "remote/path",
            "s3/key",
            MagicMock(),
            MagicMock(),
            mock_s3_resource,
            context=context,
        )

        assert result is False
        mock_reader.close.assert_called()


class TestPoSoRawToProcessedAdvanced:
    """Advanced tests for po_so_raw_to_processed."""

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "_po_so_upload_csv_to_s3")
    @patch.object(po_so, "clean_dataframe")
    @patch.object(po_so, "_po_so_parse_file_from_bytes")
    @patch.object(po_so, "_po_so_get_processed_files_from_s3")
    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_raw_to_processed_skip_already_processed(
        self,
        mock_processed: MagicMock,
        mock_parse: MagicMock,
        mock_clean: MagicMock,
        mock_upload: MagicMock,
    ) -> None:
        """Test raw to processed skips already processed files."""
        mock_processed.return_value = {"file1.csv"}

        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client

        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [
            {"Contents": [{"Key": "raw/2025-11/file1.csv.gz"}]}
        ]

        context = build_asset_context()
        po_so.po_so_raw_to_processed(context, mock_s3)

        # No upload because file already processed
        mock_upload.assert_not_called()

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "_po_so_upload_csv_to_s3")
    @patch.object(po_so, "clean_dataframe")
    @patch.object(po_so, "_po_so_parse_file_from_bytes")
    @patch.object(po_so, "_po_so_get_processed_files_from_s3")
    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_raw_to_processed_handles_parse_error(
        self,
        mock_processed: MagicMock,
        mock_parse: MagicMock,
        mock_clean: MagicMock,
        mock_upload: MagicMock,
    ) -> None:
        """Test raw to processed handles parse errors gracefully."""
        mock_processed.return_value = set()

        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client

        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [
            {"Contents": [{"Key": "raw/2025-11/bad.csv.gz"}]}
        ]

        compressed_data = gzip.compress(b"col1,col2\n1,2\n")
        mock_obj = {"Body": io.BytesIO(compressed_data)}
        mock_client.get_object.return_value = mock_obj

        # Parse returns empty dataframe
        mock_parse.return_value = pd.DataFrame()

        context = build_asset_context()
        po_so.po_so_raw_to_processed(context, mock_s3)

        # No upload because df is empty
        mock_upload.assert_not_called()


class TestPoSoS3ToSnowflakeAdvanced:
    """Advanced tests for po_so_s3_to_snowflake."""

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "_PO_SO_START_DATE", datetime(2025, 1, 1))
    @patch.object(po_so, "create_file_formats")
    @patch.object(po_so, "create_stage_in_snowflake")
    @patch.object(po_so, "set_database_and_schema")
    @patch.object(po_so, "copy_into_table")
    @patch.object(po_so, "create_table_with_columns")
    @patch.object(po_so, "get_loaded_files_from_snowflake")
    @patch.object(po_so, "infer_columns_from_s3")
    @patch.object(po_so, "_po_so_get_all_s3_files")
    @patch.object(po_so, "load_dotenv")
    def test_s3_to_snowflake_no_files(
        self,
        mock_load_env: MagicMock,
        mock_get_files: MagicMock,
        mock_infer: MagicMock,
        mock_loaded: MagicMock,
        mock_create: MagicMock,
        mock_copy: MagicMock,
        mock_set_db: MagicMock,
        mock_stage: MagicMock,
        mock_file_formats: MagicMock,
    ) -> None:
        """Test S3 to Snowflake with no files returns early."""
        mock_get_files.return_value = []

        context = build_asset_context()
        mock_s3 = MagicMock()
        mock_snowflake = MagicMock()
        mock_conn = MagicMock()
        mock_snowflake.get_connection.return_value.__enter__.return_value = (
            mock_conn
        )

        po_so.po_so_s3_to_snowflake(context, mock_s3, mock_snowflake)

        # Should return early, no table creation
        mock_create.assert_not_called()

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "_PO_SO_START_DATE", datetime(2025, 1, 1))
    @patch.object(po_so, "create_file_formats")
    @patch.object(po_so, "create_stage_in_snowflake")
    @patch.object(po_so, "set_database_and_schema")
    @patch.object(po_so, "copy_into_table")
    @patch.object(po_so, "create_table_with_columns")
    @patch.object(po_so, "get_loaded_files_from_snowflake")
    @patch.object(po_so, "infer_columns_from_s3")
    @patch.object(po_so, "_po_so_get_all_s3_files")
    @patch.object(po_so, "load_dotenv")
    def test_s3_to_snowflake_all_loaded(
        self,
        mock_load_env: MagicMock,
        mock_get_files: MagicMock,
        mock_infer: MagicMock,
        mock_loaded: MagicMock,
        mock_create: MagicMock,
        mock_copy: MagicMock,
        mock_set_db: MagicMock,
        mock_stage: MagicMock,
        mock_file_formats: MagicMock,
    ) -> None:
        """Test S3 to Snowflake when all files already loaded."""
        mock_get_files.return_value = [
            ("2025-11/PO_SO_20251115.csv", datetime(2025, 11, 15))
        ]
        mock_infer.return_value = ["col1", "col2"]
        # File already in loaded_files
        mock_loaded.return_value = {"PO_SO_20251115.csv"}

        context = build_asset_context()
        mock_s3 = MagicMock()
        mock_snowflake = MagicMock()
        mock_conn = MagicMock()
        mock_snowflake.get_connection.return_value.__enter__.return_value = (
            mock_conn
        )

        po_so.po_so_s3_to_snowflake(context, mock_s3, mock_snowflake)

        # Should return early, no copy
        mock_copy.assert_not_called()

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", True)
    @patch.object(po_so, "_PO_SO_START_DATE", datetime(2025, 1, 1))
    @patch.object(po_so, "create_file_formats")
    @patch.object(po_so, "create_stage_in_snowflake")
    @patch.object(po_so, "set_database_and_schema")
    @patch.object(po_so, "copy_into_table")
    @patch.object(po_so, "create_table_with_columns")
    @patch.object(po_so, "get_loaded_files_from_snowflake")
    @patch.object(po_so, "infer_columns_from_s3")
    @patch.object(po_so, "_po_so_get_all_s3_files")
    @patch.object(po_so, "load_dotenv")
    def test_s3_to_snowflake_latest_only(
        self,
        mock_load_env: MagicMock,
        mock_get_files: MagicMock,
        mock_infer: MagicMock,
        mock_loaded: MagicMock,
        mock_create: MagicMock,
        mock_copy: MagicMock,
        mock_set_db: MagicMock,
        mock_stage: MagicMock,
        mock_file_formats: MagicMock,
    ) -> None:
        """Test S3 to Snowflake with latest only mode."""
        mock_get_files.return_value = [
            ("2025-11/PO_SO_20251101.csv", datetime(2025, 11, 1)),
            ("2025-11/PO_SO_20251115.csv", datetime(2025, 11, 15)),
        ]
        mock_infer.return_value = ["col1", "col2"]
        mock_loaded.return_value = set()

        context = build_asset_context()
        mock_s3 = MagicMock()
        mock_snowflake = MagicMock()
        mock_conn = MagicMock()
        mock_snowflake.get_connection.return_value.__enter__.return_value = (
            mock_conn
        )

        po_so.po_so_s3_to_snowflake(context, mock_s3, mock_snowflake)

        # Only one file loaded (latest)
        assert mock_copy.call_count == 1


class TestPoSoCoverageBoost:
    """Additional tests to boost coverage to 85%."""

    @patch.object(po_so, "load_dotenv")
    @patch.object(po_so, "_po_so_stream_to_s3_raw")
    @patch.object(po_so, "_po_so_filter_raw_files")
    @patch.object(po_so, "_po_so_get_sftp_files")
    @patch.object(po_so, "_po_so_ensure_keepalive")
    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_sftp_to_s3_s3_scan_error(
        self,
        mock_keepalive: MagicMock,
        mock_get_files: MagicMock,
        mock_filter: MagicMock,
        mock_stream: MagicMock,
        mock_load_env: MagicMock,
    ) -> None:
        """Test SFTP to S3 handles S3 scanning errors gracefully."""
        mock_file = MagicMock()
        mock_file.filename = "test.csv"
        mock_file.st_mtime = 1000

        mock_get_files.return_value = [mock_file]
        mock_filter.return_value = (
            [mock_file],
            {"uploaded": 0, "date": 0, "excluded": 0},
        )
        mock_stream.return_value = True

        # Mock S3 client that fails during pagination
        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client
        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.side_effect = Exception("S3 scan error")

        mock_sftp = MagicMock()
        mock_sftp_client = MagicMock()
        mock_sftp.get_client.return_value = mock_sftp_client

        context = build_asset_context()
        # Should continue despite S3 scan error
        po_so.po_so_sftp_to_s3_raw(context, mock_s3, mock_sftp)

        # Upload should still happen
        mock_stream.assert_called_once()

    @patch.object(po_so, "load_dotenv")
    @patch.object(po_so, "_po_so_stream_to_s3_raw")
    @patch.object(po_so, "_po_so_filter_raw_files")
    @patch.object(po_so, "_po_so_get_sftp_files")
    @patch.object(po_so, "_po_so_ensure_keepalive")
    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_sftp_to_s3_no_files_to_upload(
        self,
        mock_keepalive: MagicMock,
        mock_get_files: MagicMock,
        mock_filter: MagicMock,
        mock_stream: MagicMock,
        mock_load_env: MagicMock,
    ) -> None:
        """Test SFTP to S3 returns early when no files to upload."""
        mock_file = MagicMock()
        mock_file.filename = "test.csv"

        mock_get_files.return_value = [mock_file]
        # Filter returns empty list
        mock_filter.return_value = (
            [],
            {"uploaded": 1, "date": 0, "excluded": 0},
        )

        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client
        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = []

        mock_sftp = MagicMock()
        mock_sftp_client = MagicMock()
        mock_sftp.get_client.return_value = mock_sftp_client

        context = build_asset_context()
        po_so.po_so_sftp_to_s3_raw(context, mock_s3, mock_sftp)

        # No upload should happen
        mock_stream.assert_not_called()

    def test_parse_file_excel_error(self) -> None:
        """Test parse file handles Excel parsing errors."""
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".xlsx", delete=False
        ) as f:
            f.write("invalid excel content")
            temp_path = f.name

        try:
            context = build_asset_context()
            df = po_so._po_so_parse_file(temp_path, "test.xlsx", context)
            # Should return empty dataframe on error
            assert df.empty
        finally:
            os.unlink(temp_path)

    @patch.object(po_so, "_po_so_ensure_keepalive")
    def test_resumable_reader_reconnect_failure(
        self, mock_keepalive: MagicMock
    ) -> None:
        """Test reader handles reconnect failures."""
        mock_sftp_client = MagicMock()
        mock_sftp_resource = MagicMock()

        file_mock = MagicMock()
        # First read fails
        file_mock.read.side_effect = Exception("Read error")
        mock_sftp_client.open.return_value = file_mock

        # Reconnect also fails
        mock_sftp_resource.get_client.side_effect = RuntimeError(
            "Reconnect failed"
        )

        context = build_asset_context()
        reader = po_so._ResumableSFTPReader(
            "test.csv", mock_sftp_client, mock_sftp_resource, context
        )

        # Should raise on reconnect failure
        with pytest.raises(RuntimeError):
            reader.read(8)

    def test_streaming_gzip_close(self) -> None:
        """Test StreamingGzipReader close method."""
        upstream = MagicMock()
        upstream.read.return_value = b""
        reader = po_so._StreamingGzipReader(upstream)

        # Read to finish
        reader.read()

        # Close should work
        reader.close()
        upstream.close.assert_called_once()

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "_po_so_upload_csv_to_s3")
    @patch.object(po_so, "clean_dataframe")
    @patch.object(po_so, "_po_so_parse_file_from_bytes")
    @patch.object(po_so, "_po_so_get_processed_files_from_s3")
    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_raw_to_processed_no_raw_files(
        self,
        mock_processed: MagicMock,
        mock_parse: MagicMock,
        mock_clean: MagicMock,
        mock_upload: MagicMock,
    ) -> None:
        """Test raw to processed when no raw files exist."""
        mock_processed.return_value = set()

        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client

        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        # No raw files
        mock_paginator.paginate.return_value = []

        context = build_asset_context()
        po_so.po_so_raw_to_processed(context, mock_s3)

        # No processing should happen
        mock_upload.assert_not_called()

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "_po_so_upload_csv_to_s3")
    @patch.object(po_so, "clean_dataframe")
    @patch.object(po_so, "_po_so_parse_file_from_bytes")
    @patch.object(po_so, "_po_so_get_processed_files_from_s3")
    @patch.object(po_so, "BUCKET", "test-bucket")
    def test_raw_to_processed_decompression_error(
        self,
        mock_processed: MagicMock,
        mock_parse: MagicMock,
        mock_clean: MagicMock,
        mock_upload: MagicMock,
    ) -> None:
        """Test raw to processed handles decompression errors."""
        mock_processed.return_value = set()

        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client

        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [
            {"Contents": [{"Key": "raw/2025-11/bad.csv.gz"}]}
        ]

        # Return invalid gzip data
        mock_obj = {"Body": io.BytesIO(b"not gzipped data")}
        mock_client.get_object.return_value = mock_obj

        context = build_asset_context()
        # Should handle error gracefully
        po_so.po_so_raw_to_processed(context, mock_s3)

        # No upload due to error
        mock_upload.assert_not_called()

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "_PO_SO_START_DATE", datetime(2025, 1, 1))
    @patch.object(po_so, "create_file_formats")
    @patch.object(po_so, "create_stage_in_snowflake")
    @patch.object(po_so, "set_database_and_schema")
    @patch.object(po_so, "copy_into_table")
    @patch.object(po_so, "create_table_with_columns")
    @patch.object(po_so, "get_loaded_files_from_snowflake")
    @patch.object(po_so, "infer_columns_from_s3")
    @patch.object(po_so, "_po_so_get_all_s3_files")
    @patch.object(po_so, "load_dotenv")
    def test_s3_to_snowflake_filters_old_files(
        self,
        mock_load_env: MagicMock,
        mock_get_files: MagicMock,
        mock_infer: MagicMock,
        mock_loaded: MagicMock,
        mock_create: MagicMock,
        mock_copy: MagicMock,
        mock_set_db: MagicMock,
        mock_stage: MagicMock,
        mock_file_formats: MagicMock,
    ) -> None:
        """Test S3 to Snowflake filters files before start date."""
        # Return file before start date
        mock_get_files.return_value = [
            ("2024-12/PO_SO_20241215.csv", datetime(2024, 12, 15))
        ]
        mock_infer.return_value = ["col1", "col2"]
        mock_loaded.return_value = set()

        context = build_asset_context()
        mock_s3 = MagicMock()
        mock_snowflake = MagicMock()
        mock_conn = MagicMock()
        mock_snowflake.get_connection.return_value.__enter__.return_value = (
            mock_conn
        )

        po_so.po_so_s3_to_snowflake(context, mock_s3, mock_snowflake)

        # No file should be loaded (filtered by date)
        mock_copy.assert_not_called()

    def test_parse_file_from_bytes_excel(self) -> None:
        """Test parsing Excel file from bytes."""
        # Create minimal Excel content (just test the path)
        context = build_asset_context()

        # For xlsx, it will fail to parse but should return empty df
        df = po_so._po_so_parse_file_from_bytes(
            b"invalid", "test.xlsx", context
        )
        assert isinstance(df, pd.DataFrame)

    @patch.object(po_so, "BUCKET", "test-bucket")
    @patch.object(po_so, "_StreamingGzipReader")
    @patch.object(po_so, "_ResumableSFTPReader")
    def test_stream_to_s3_runtime_error(
        self,
        mock_sftp_reader: MagicMock,
        mock_gzip_reader: MagicMock,
    ) -> None:
        """Test stream to S3 handles RuntimeError during upload."""
        mock_s3_resource = MagicMock()
        mock_client = MagicMock()
        mock_s3_resource.get_client.return_value = mock_client
        mock_client.upload_fileobj.side_effect = RuntimeError("Upload failed")

        mock_reader = MagicMock()
        mock_sftp_reader.return_value = mock_reader
        mock_gzip_reader.return_value = MagicMock()

        context = build_asset_context()
        result = po_so._po_so_stream_to_s3_raw(
            "remote/path.xlsx",
            "s3/key.xlsx.gz",
            MagicMock(),
            MagicMock(),
            mock_s3_resource,
            context=context,
        )

        # Should return False and close reader
        assert result is False
        mock_reader.close.assert_called()

    @patch.object(po_so, "BUCKET", "test-bucket")
    @patch.object(po_so, "_StreamingGzipReader")
    @patch.object(po_so, "_ResumableSFTPReader")
    def test_stream_to_s3_general_exception(
        self,
        mock_sftp_reader: MagicMock,
        mock_gzip_reader: MagicMock,
    ) -> None:
        """Test stream to S3 handles general exceptions."""
        mock_s3_resource = MagicMock()
        mock_s3_resource.get_client.side_effect = Exception("Connection error")

        mock_reader = MagicMock()
        mock_sftp_reader.return_value = mock_reader
        mock_gzip_reader.return_value = MagicMock()

        context = build_asset_context()
        result = po_so._po_so_stream_to_s3_raw(
            "remote/path.csv",
            "s3/key.csv.gz",
            MagicMock(),
            MagicMock(),
            mock_s3_resource,
            context=context,
        )

        assert result is False

    @patch.object(po_so, "_po_so_ensure_keepalive")
    def test_resumable_reader_eof_handling(
        self, mock_keepalive: MagicMock
    ) -> None:
        """Test reader handles EOF correctly."""
        mock_sftp_client = MagicMock()
        file_mock = MagicMock()
        # Return empty bytes to signal EOF
        file_mock.read.return_value = b""
        mock_sftp_client.open.return_value = file_mock

        context = build_asset_context()
        reader = po_so._ResumableSFTPReader(
            "test.csv", mock_sftp_client, MagicMock(), context
        )

        # First read should set EOF
        data1 = reader.read(100)
        assert data1 == b""

        # Subsequent reads should return empty immediately
        data2 = reader.read(100)
        assert data2 == b""

    @patch.object(po_so, "PO_SO_PROCESS_LATEST_ONLY", False)
    @patch.object(po_so, "_po_so_upload_csv_to_s3")
    @patch.object(po_so, "clean_dataframe")
    @patch.object(po_so, "_po_so_parse_file_from_bytes")
    @patch.object(po_so, "_po_so_get_processed_files_from_s3")
    @patch.object(po_so, "BUCKET", "test-bucket")
    @patch.object(po_so, "PO_SO_S3_BASE_PATH", "processed")
    def test_raw_to_processed_upload_failure(
        self,
        mock_processed: MagicMock,
        mock_parse: MagicMock,
        mock_clean: MagicMock,
        mock_upload: MagicMock,
    ) -> None:
        """Test raw to processed continues on upload failure."""
        mock_processed.return_value = set()

        mock_s3 = MagicMock()
        mock_client = MagicMock()
        mock_s3.get_client.return_value = mock_client

        mock_paginator = MagicMock()
        mock_client.get_paginator.return_value = mock_paginator
        mock_paginator.paginate.return_value = [
            {"Contents": [{"Key": "raw/2025-11/test.csv.gz"}]}
        ]

        compressed_data = gzip.compress(b"col1,col2\n1,2\n")
        mock_obj = {"Body": io.BytesIO(compressed_data)}
        mock_client.get_object.return_value = mock_obj

        mock_df = pd.DataFrame({"col1": [1], "col2": [2]})
        mock_parse.return_value = mock_df
        mock_clean.return_value = mock_df
        # Upload fails
        mock_upload.return_value = False

        context = build_asset_context()
        # Should not raise despite upload failure
        po_so.po_so_raw_to_processed(context, mock_s3)

        mock_upload.assert_called_once()
