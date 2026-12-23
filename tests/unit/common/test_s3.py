"""Unit tests for sharkninja.common.s3 helpers."""

import datetime
from unittest import mock

from sharkninja.common import s3


class TestDownloadS3Bytes:
    """Tests for download_s3_bytes."""

    def test_returns_body_bytes(self) -> None:
        """Returned bytes match the S3 object body."""
        client = mock.MagicMock()
        body = mock.MagicMock()
        body.read.return_value = b"file-content"
        client.get_object.return_value = {"Body": body}

        result = s3.download_s3_bytes(client, "bucket", "key")

        assert result == b"file-content"
        client.get_object.assert_called_once_with(Bucket="bucket", Key="key")


class TestGetS3Etag:
    """Tests for get_s3_etag."""

    def test_returns_etag(self) -> None:
        """Returned string matches the ETag header."""
        client = mock.MagicMock()
        client.head_object.return_value = {"ETag": '"abc123"'}

        result = s3.get_s3_etag(client, "bucket", "key")

        assert result == '"abc123"'
        client.head_object.assert_called_once_with(Bucket="bucket", Key="key")


class TestGetS3Head:
    """Tests for get_s3_head."""

    def test_returns_head_metadata(self) -> None:
        """The returned dictionary is the head_object response."""
        client = mock.MagicMock()
        stamp = datetime.datetime(2026, 11, 12, tzinfo=datetime.timezone.utc)
        client.head_object.return_value = {
            "ETag": '"abc123"',
            "LastModified": stamp,
        }

        result = s3.get_s3_head(client, "bucket", "key")

        assert result["LastModified"] == stamp
        assert result["ETag"] == '"abc123"'
        client.head_object.assert_called_once_with(Bucket="bucket", Key="key")


class TestFindLatestS3FileByName:
    """Tests for find_latest_s3_file_by_name."""

    def test_handles_pagination(self) -> None:
        """Pagination tokens are followed until all pages are consumed."""
        client = mock.MagicMock()
        client.list_objects_v2.side_effect = [
            {
                "Contents": [{"Key": "p/file_a.csv"}],
                "IsTruncated": True,
                "NextContinuationToken": "tok",
            },
            {
                "Contents": [{"Key": "p/file_b.csv"}],
                "IsTruncated": False,
            },
        ]

        result = s3.find_latest_s3_file_by_name(
            client, "bucket", "p/", r"file_\w+\.csv"
        )

        assert result == "p/file_b.csv"
        assert client.list_objects_v2.call_count == 2

    def test_empty_bucket_returns_none(self) -> None:
        """None is returned when there are no objects at all."""
        client = mock.MagicMock()
        client.list_objects_v2.return_value = {"IsTruncated": False}

        result = s3.find_latest_s3_file_by_name(
            client, "bucket", "p/", r"\.csv$"
        )

        assert result is None


class TestListS3KeysByPattern:
    """Tests for list_s3_keys_by_pattern."""

    def test_returns_matches_and_scanned_count(self) -> None:
        """The helper returns only the matching keys and the number of keys it scanned."""
        client = mock.MagicMock()
        client.list_objects_v2.return_value = {
            "Contents": [{"Key": "p/a.csv"}, {"Key": "p/b.txt"}],
            "IsTruncated": False,
        }

        keys, scanned = s3.list_s3_keys_by_pattern(
            client, "bucket", "p/", r"\.csv$"
        )

        assert keys == ["p/a.csv"]
        assert scanned == 2
