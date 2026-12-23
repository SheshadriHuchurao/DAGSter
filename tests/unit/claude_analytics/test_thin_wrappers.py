"""Unit tests for the thin paginated-endpoint wrappers in _api."""

import pathlib
from unittest.mock import MagicMock, patch

from sharkninja.claude_analytics import _api, _constants


class TestThinWrappers:
    """Smoke tests for fetch_user_activity, fetch_chat_project_usage,
    fetch_skill_usage, and fetch_connector_usage.

    These functions are thin delegates to fetch_paginated_endpoint; the tests
    confirm each wrapper forwards to the correct endpoint URL so a future
    copy-paste error would be caught immediately.
    """

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_user_activity_hits_users_endpoint(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """fetch_user_activity calls the USERS_ENDPOINT."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_user_activity(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_args[0][0] == _constants.USERS_ENDPOINT

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_chat_project_usage_hits_projects_endpoint(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """fetch_chat_project_usage calls the PROJECTS_ENDPOINT."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_chat_project_usage(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_args[0][0] == _constants.PROJECTS_ENDPOINT

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_skill_usage_hits_skills_endpoint(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """fetch_skill_usage calls the SKILLS_ENDPOINT."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_skill_usage(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_args[0][0] == _constants.SKILLS_ENDPOINT

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_connector_usage_hits_connectors_endpoint(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """fetch_connector_usage calls the CONNECTORS_ENDPOINT."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_connector_usage(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_args[0][0] == _constants.CONNECTORS_ENDPOINT
