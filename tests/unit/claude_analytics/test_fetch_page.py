"""Unit tests for sharkninja.claude_analytics._api._fetch_page."""

from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.claude_analytics import _constants
from sharkninja.claude_analytics._api import _fetch_page


class TestFetchPage:
    """Tests for _fetch_page."""

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_builds_request_with_date_and_limit(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Sends date, limit, and api-key header to the endpoint."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}
        _fetch_page(
            "api_key_123",
            "https://api.example.com/v1/users",
            "2026-01-15",
            None,
            MagicMock(),
        )

        call_kwargs = mock_get.call_args[1]
        assert call_kwargs["params"]["date"] == "2026-01-15"
        assert call_kwargs["params"]["limit"] == _constants.PAGE_SIZE
        assert call_kwargs["headers"]["x-api-key"] == "api_key_123"

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_includes_page_token_when_provided(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Includes the page token param when a cursor is supplied."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}
        _fetch_page(
            "key",
            "https://example.com",
            "2026-01-01",
            "cursor_xyz",
            MagicMock(),
        )

        params = mock_get.call_args[1]["params"]
        assert params["page"] == "cursor_xyz"

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_omits_page_token_when_none(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Omits the page param when no cursor is supplied."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}
        _fetch_page(
            "key", "https://example.com", "2026-01-01", None, MagicMock()
        )

        params = mock_get.call_args[1]["params"]
        assert "page" not in params

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_raises_on_http_error(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Raises on non-retryable error responses."""
        mock_get.return_value.status_code = 401
        mock_get.return_value.raise_for_status.side_effect = (
            requests.HTTPError("401")
        )
        with pytest.raises(requests.HTTPError):
            _fetch_page(
                "key", "https://example.com", "2026-01-01", None, MagicMock()
            )
