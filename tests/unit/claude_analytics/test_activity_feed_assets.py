"""Unit tests for the activity feed asset wiring.

The activity feed assets are partition-keyed: report_date comes from
context.partition_key (a UTC day), not date.today() or a path name. These
tests pin the table/stage/column/prefix constants and the delete-by-date ->
copy ordering so a copy-paste error from a sibling pipeline is caught.
"""

import pathlib
from unittest.mock import MagicMock, patch

import pytest

import dagster
from sharkninja.claude_analytics import _constants
from sharkninja.claude_analytics.assets.activity_feed import (
    _COLUMN_NAME,
    claude_activity_feed_in_s3,
    claude_load_activity_feed_to_snowflake,
)

# A fixed past UTC day used as the partition key probe value.
_PARTITION = "2026-06-21"


class TestClaudeActivityFeedInS3:
    """report_date = context.partition_key -> S3_PREFIX_ACTIVITY_FEED/<partition>."""

    def _make_s3_resource(self) -> MagicMock:
        s3_resource = MagicMock()
        s3_client = MagicMock()
        s3_resource.get_client.return_value = s3_client
        paginator = MagicMock()
        s3_client.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {}
        ]  # no Contents — nothing to delete
        return s3_resource

    def test_returned_prefix_uses_partition_key(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
    ) -> None:
        """Returned prefix is S3_PREFIX_ACTIVITY_FEED/<partition_key>."""
        monkeypatch.setenv("DAGSTER_AWS_BUCKET", "test-bucket")

        result = claude_activity_feed_in_s3(
            context=dagster.build_op_context(partition_key=_PARTITION),
            activity_feed_files=tmp_path,
            new_s3_resource=self._make_s3_resource(),
        )

        assert result == f"{_constants.S3_PREFIX_ACTIVITY_FEED}/{_PARTITION}"

    def test_upload_key_contains_partition_date(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
    ) -> None:
        """Each page file is uploaded under a key containing the partition date."""
        monkeypatch.setenv("DAGSTER_AWS_BUCKET", "test-bucket")
        (tmp_path / "activity_feed_page_1.json").write_text("[]")
        s3_resource = self._make_s3_resource()
        s3_client = s3_resource.get_client()

        claude_activity_feed_in_s3(
            context=dagster.build_op_context(partition_key=_PARTITION),
            activity_feed_files=tmp_path,
            new_s3_resource=s3_resource,
        )

        # upload_file(local_path, bucket, s3_key) — index 2 is the S3 key
        upload_key = s3_client.upload_file.call_args[0][2]
        assert f"/{_PARTITION}/" in upload_key


class TestClaudeLoadActivityFeedToSnowflake:
    """report_date = context.partition_key; delete_by_date runs before copy."""

    def _call_asset(self) -> MagicMock:
        """Runs the load asset; returns the mock Snowflake client."""
        mock_client = MagicMock()
        with patch(
            "sharkninja.claude_analytics.assets.activity_feed._snowflake.Client",
            return_value=mock_client,
        ):
            claude_load_activity_feed_to_snowflake(
                context=dagster.build_op_context(partition_key=_PARTITION),
                activity_feed_stage=_constants.ACTIVITY_FEED_STAGE,
                snowflake=MagicMock(),
            )
        return mock_client

    def test_copy_into_table_receives_table_column_and_partition(self) -> None:
        """copy_into_table gets the activity-feed table, column, and partition date."""
        mock_client = self._call_asset()

        table, stage, column, report_date = (
            mock_client.copy_into_table.call_args[0]
        )
        assert table == _constants.ACTIVITY_FEED_TABLE
        assert stage == _constants.ACTIVITY_FEED_STAGE
        assert column == _COLUMN_NAME
        assert report_date == _PARTITION

    def test_delete_by_date_called_before_copy(self) -> None:
        """delete_by_date is always called before copy_into_table (idempotent re-runs)."""
        call_order: list[str] = []
        mock_client = MagicMock()
        mock_client.delete_by_date.side_effect = lambda *_: call_order.append(
            "delete"
        )
        mock_client.copy_into_table.side_effect = lambda *_: call_order.append(
            "copy"
        )

        with patch(
            "sharkninja.claude_analytics.assets.activity_feed._snowflake.Client",
            return_value=mock_client,
        ):
            claude_load_activity_feed_to_snowflake(
                context=dagster.build_op_context(partition_key=_PARTITION),
                activity_feed_stage=_constants.ACTIVITY_FEED_STAGE,
                snowflake=MagicMock(),
            )

        assert call_order == ["delete", "copy"]
        delete_args = mock_client.delete_by_date.call_args[0]
        assert delete_args == (_constants.ACTIVITY_FEED_TABLE, _PARTITION)
