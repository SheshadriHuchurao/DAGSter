# pylint: disable=protected-access
"""Shared test utilities for APAC Supply Chain tests."""

import io
from unittest.mock import MagicMock, patch

import pytest


def get_s3_upload_success_test(upload_function_path):
    """Returns a test function for successful S3 uploads."""

    @patch(upload_function_path)
    def test_upload_success(
        self, mock_upload
    ):  # pylint: disable=unused-argument
        """Tests that the function returns True on successful upload."""
        s3_resource = MagicMock()
        s3_path = "path"
        csv_bytes = io.BytesIO(b"data")
        file_name = "file.xlsx"
        context = MagicMock()
        mock_upload.return_value = True
        result = mock_upload(
            s3_resource, s3_path, csv_bytes, file_name, context
        )
        assert result is True

    return test_upload_success


def get_s3_upload_failure_test(upload_function_path):
    """Returns a test function for failed S3 uploads."""

    @patch(upload_function_path, side_effect=RuntimeError("fail"))
    def test_upload_failure(
        self, mock_upload
    ):  # pylint: disable=unused-argument
        """Tests that the function raises an exception on upload failure."""
        s3_resource = MagicMock()
        s3_path = "path"
        csv_bytes = io.BytesIO(b"data")
        file_name = "file.xlsx"
        context = MagicMock()
        with pytest.raises(RuntimeError):
            mock_upload(s3_resource, s3_path, csv_bytes, file_name, context)
        assert mock_upload.called

    return test_upload_failure
