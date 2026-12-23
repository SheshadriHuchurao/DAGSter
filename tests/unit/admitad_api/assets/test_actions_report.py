"""Unit tests for sharkninja.admitad_api.assets.actions_report."""

import datetime
import pathlib
from typing import Any, cast
from unittest.mock import MagicMock, patch

from sharkninja.admitad_api import _constants
from sharkninja.admitad_api.assets import actions_report


class TestAdmitadAccessToken:
    """Tests for the admitad_access_token asset."""

    @patch(
        "sharkninja.admitad_api.assets.actions_report._api.get_access_token",
        return_value="test_token",
    )
    @patch("sharkninja.admitad_api.assets.actions_report.dagster.EnvVar")
    def test_returns_token(
        self, mock_envvar: MagicMock, mock_get_token: MagicMock
    ) -> None:
        """Obtains and returns an access token."""
        mock_envvar.return_value.get_value.side_effect = [
            "client_id_val",
            "client_secret_val",
        ]
        context = MagicMock()
        asset = actions_report.admitad_access_token
        compute_fn: Any = asset.op.compute_fn.decorated_fn  # type: ignore[union-attr]
        token = compute_fn(cast(Any, context))
        assert token == "test_token"
        mock_get_token.assert_called_once_with(
            "client_id_val", "client_secret_val"
        )


class TestAdmitadActionsFiles:
    """Tests for the admitad_actions_files asset."""

    @patch(
        "sharkninja.admitad_api.assets.actions_report._api.fetch_actions_report"
    )
    @patch("sharkninja.admitad_api.assets.actions_report.dagster.EnvVar")
    def test_downloads_files(
        self, mock_envvar: MagicMock, mock_fetch: MagicMock
    ) -> None:
        """Fetches actions report and returns the output directory."""
        mock_envvar.return_value.get_value.return_value = "144633"
        expected_dir = pathlib.Path("/tmp/admitad")
        mock_fetch.return_value = expected_dir
        context = MagicMock()

        asset = actions_report.admitad_actions_files
        compute_fn: Any = asset.op.compute_fn.decorated_fn  # type: ignore[union-attr]
        result = compute_fn(
            cast(Any, context),
            actions_report.ActionsReportConfig(),
            "test_token",
        )

        assert result == expected_dir
        mock_fetch.assert_called_once()
        call_kwargs = mock_fetch.call_args[1]
        config = call_kwargs["config"]
        assert config.access_token == "test_token"
        assert config.campaign_id == "144633"
        today = datetime.date.today()
        expected_start = today - datetime.timedelta(
            days=_constants.LOOKBACK_DAYS
        )
        assert config.start_date == expected_start.strftime(
            _constants.DATE_FORMAT
        )
        assert config.end_date == today.strftime(_constants.DATE_FORMAT)

    @patch(
        "sharkninja.admitad_api.assets.actions_report._api.fetch_actions_report"
    )
    @patch("sharkninja.admitad_api.assets.actions_report.dagster.EnvVar")
    def test_uses_explicit_date_range(
        self, mock_envvar: MagicMock, mock_fetch: MagicMock
    ) -> None:
        """Passes an explicit backfill date range to the API client."""
        mock_envvar.return_value.get_value.return_value = "144633"
        mock_fetch.return_value = pathlib.Path("/tmp/admitad")
        context = MagicMock()

        asset = actions_report.admitad_actions_files
        compute_fn: Any = asset.op.compute_fn.decorated_fn  # type: ignore[union-attr]
        compute_fn(
            cast(Any, context),
            actions_report.ActionsReportConfig(
                start_date="01.01.2010", end_date="31.12.2025"
            ),
            "test_token",
        )

        config = mock_fetch.call_args[1]["config"]
        assert config.start_date == "01.01.2010"
        assert config.end_date == "31.12.2025"


class TestAdmitadActionsInS3:
    """Tests for the admitad_actions_in_s3 asset."""

    @patch("sharkninja.admitad_api.assets.actions_report.dagster.EnvVar")
    def test_uploads_files_to_s3(
        self, mock_envvar: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """Uploads JSON files to S3 and returns the prefix."""
        mock_envvar.return_value.get_value.return_value = "test-bucket"
        (tmp_path / "page_1.json").write_text("[{}]")
        (tmp_path / "page_2.json").write_text("[{}]")

        context = MagicMock()
        s3_resource = MagicMock()
        s3_client = MagicMock()
        s3_resource.get_client.return_value = s3_client
        s3_client.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": "old/file.json"}]}
        ]

        asset = actions_report.admitad_actions_in_s3
        compute_fn: Any = asset.op.compute_fn.decorated_fn  # type: ignore[union-attr]
        result = compute_fn(cast(Any, context), tmp_path, s3_resource)

        assert result == _constants.S3_PREFIX
        s3_client.delete_object.assert_called_once()
        assert s3_client.upload_file.call_count == 2

    @patch("sharkninja.admitad_api.assets.actions_report.dagster.EnvVar")
    def test_clears_existing_s3_objects(
        self, mock_envvar: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """Deletes existing objects at the S3 prefix before uploading."""
        mock_envvar.return_value.get_value.return_value = "test-bucket"

        context = MagicMock()
        s3_resource = MagicMock()
        s3_client = MagicMock()
        s3_resource.get_client.return_value = s3_client
        s3_client.get_paginator.return_value.paginate.return_value = [
            {
                "Contents": [
                    {"Key": "admitad_api/actions/old1.json"},
                    {"Key": "admitad_api/actions/old2.json"},
                ]
            }
        ]

        asset = actions_report.admitad_actions_in_s3
        compute_fn: Any = asset.op.compute_fn.decorated_fn  # type: ignore[union-attr]
        compute_fn(cast(Any, context), tmp_path, s3_resource)

        assert s3_client.delete_object.call_count == 2


class TestAdmitadActionsSnowflakeStage:
    """Tests for the admitad_actions_snowflake_stage asset."""

    @patch("sharkninja.admitad_api.assets.actions_report._snowflake.Client")
    def test_creates_table_and_stage(self, mock_client_cls: MagicMock) -> None:
        """Creates Snowflake table and stage, returns their names."""
        context = MagicMock()
        snowflake = MagicMock()
        conn = MagicMock()
        snowflake.get_connection.return_value.__enter__.return_value = conn
        mock_client = MagicMock()
        mock_client_cls.return_value = mock_client

        asset = actions_report.admitad_actions_snowflake_stage
        compute_fn: Any = asset.op.compute_fn.decorated_fn  # type: ignore[union-attr]
        result = compute_fn(
            cast(Any, context), "admitad_api/actions", snowflake
        )

        assert result == (_constants.ACTIONS_STAGE, _constants.ACTIONS_TABLE)
        mock_client.create_table.assert_called_once_with(
            _constants.ACTIONS_TABLE, "action_data"
        )
        mock_client.create_stage_from_env_vars.assert_called_once_with(
            "admitad_api/actions", _constants.ACTIONS_STAGE
        )


class TestAdmitadLoadActionsToSnowflake:
    """Tests for the admitad_load_actions_to_snowflake asset."""

    @patch("sharkninja.admitad_api.assets.actions_report._snowflake.Client")
    def test_copies_data_into_table(self, mock_client_cls: MagicMock) -> None:
        """Copies data from stage into Snowflake table."""
        context = MagicMock()
        snowflake = MagicMock()
        conn = MagicMock()
        snowflake.get_connection.return_value.__enter__.return_value = conn
        mock_client = MagicMock()
        mock_client_cls.return_value = mock_client

        asset = actions_report.admitad_load_actions_to_snowflake
        compute_fn: Any = asset.op.compute_fn.decorated_fn  # type: ignore[union-attr]
        stage_and_table = (_constants.ACTIONS_STAGE, _constants.ACTIONS_TABLE)
        compute_fn(cast(Any, context), stage_and_table, snowflake)

        mock_client.copy_into_table.assert_called_once_with(
            _constants.ACTIONS_TABLE,
            _constants.ACTIONS_STAGE,
            "action_data",
        )
