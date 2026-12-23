"""Unit tests for workspace keys asset date-derivation logic.

Verifies that report_date is derived from upstream asset outputs rather than
date.today(), so assets stay consistent when a run crosses a date boundary:

- claude_workspace_keys_in_s3  : report_date = workspace_keys_files.name
- claude_load_workspace_keys_to_snowflake : report_date = s3_prefix.rsplit("/", 1)[-1]
"""

import pathlib
from unittest.mock import MagicMock, patch

import pytest

import dagster
from sharkninja.claude_analytics import _constants
from sharkninja.claude_analytics.assets.workspace_keys import (
    claude_load_workspace_keys_to_snowflake,
    claude_workspace_keys_in_s3,
)

# A fixed past date — never equal to date.today(), making it a clear probe value.
_PAST_DATE = "2026-01-15"


class TestClaudeWorkspaceKeysInS3DateDerivation:
    """report_date = workspace_keys_files.name — date must come from the input path."""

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

    def test_returned_s3_prefix_uses_path_name(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
    ) -> None:
        """Returned prefix is S3_PREFIX_WORKSPACE_KEYS/path.name, not date.today()."""
        monkeypatch.setenv("DAGSTER_AWS_BUCKET", "test-bucket")
        files_dir = tmp_path / _PAST_DATE
        files_dir.mkdir()

        result = claude_workspace_keys_in_s3(
            context=dagster.build_op_context(),
            workspace_keys_files=files_dir,
            new_s3_resource=self._make_s3_resource(),
        )

        assert result == f"{_constants.S3_PREFIX_WORKSPACE_KEYS}/{_PAST_DATE}"

    def test_upload_key_contains_date_from_path_name(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
    ) -> None:
        """Files are uploaded under a key containing the date from workspace_keys_files.name."""
        monkeypatch.setenv("DAGSTER_AWS_BUCKET", "test-bucket")
        files_dir = tmp_path / _PAST_DATE
        files_dir.mkdir()
        (files_dir / "workspace_keys_page_1.json").write_text("[]")

        s3_resource = self._make_s3_resource()
        s3_client = s3_resource.get_client()

        claude_workspace_keys_in_s3(
            context=dagster.build_op_context(),
            workspace_keys_files=files_dir,
            new_s3_resource=s3_resource,
        )

        # upload_file(local_path, bucket, s3_key) — index 2 is the S3 key
        upload_key = s3_client.upload_file.call_args[0][2]
        assert f"/{_PAST_DATE}/" in upload_key


class TestClaudeLoadWorkspaceKeysToSnowflakeDateDerivation:
    """report_date = workspace_keys_s3_prefix.rsplit("/", 1)[-1] — date from prefix tail."""

    def _call_asset(self, s3_prefix: str) -> MagicMock:
        """Runs the load asset with the given prefix; returns the mock Snowflake client."""
        mock_client = MagicMock()
        mock_snowflake = MagicMock()

        with patch(
            "sharkninja.claude_analytics.assets.workspace_keys._snowflake.Client",
            return_value=mock_client,
        ):
            claude_load_workspace_keys_to_snowflake(
                context=dagster.build_op_context(),
                workspace_keys_stage=_constants.WORKSPACE_KEYS_STAGE,
                workspace_keys_s3_prefix=s3_prefix,
                snowflake=mock_snowflake,
            )

        return mock_client

    def test_copy_into_table_receives_date_from_prefix_tail(self) -> None:
        """copy_into_table is called with the last path component of the S3 prefix."""
        s3_prefix = f"{_constants.S3_PREFIX_WORKSPACE_KEYS}/{_PAST_DATE}"

        mock_client = self._call_asset(s3_prefix)

        _, _, _, snapshot_date_arg = mock_client.copy_into_table.call_args[0]
        assert snapshot_date_arg == _PAST_DATE

    def test_truncate_called_before_copy(self) -> None:
        """truncate_table is always called before copy_into_table."""
        call_order: list[str] = []
        mock_client = MagicMock()
        mock_client.truncate_table.side_effect = lambda *_: call_order.append(
            "truncate"
        )
        mock_client.copy_into_table.side_effect = lambda *_: call_order.append(
            "copy"
        )
        mock_snowflake = MagicMock()

        with patch(
            "sharkninja.claude_analytics.assets.workspace_keys._snowflake.Client",
            return_value=mock_client,
        ):
            claude_load_workspace_keys_to_snowflake(
                context=dagster.build_op_context(),
                workspace_keys_stage=_constants.WORKSPACE_KEYS_STAGE,
                workspace_keys_s3_prefix=f"{_constants.S3_PREFIX_WORKSPACE_KEYS}/{_PAST_DATE}",
                snowflake=mock_snowflake,
            )

        assert call_order == ["truncate", "copy"]
