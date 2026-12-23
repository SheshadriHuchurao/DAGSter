"""Unit tests for sharkninja.claude_analytics._api._request_with_retries."""

from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.claude_analytics._api import _request_with_retries


class TestRequestWithRetries:
    """Tests for _request_with_retries."""

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_returns_on_success(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Returns the response immediately on a 200."""
        mock_get.return_value.status_code = 200
        response = _request_with_retries(
            "https://example.com", {}, {}, MagicMock()
        )
        assert response.status_code == 200
        assert mock_get.call_count == 1

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_retries_on_429_and_succeeds(
        self, mock_get: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """Retries after a 429 rate-limit response and returns the success."""
        resp_429 = MagicMock()
        resp_429.status_code = 429
        resp_429.headers = {}
        resp_200 = MagicMock()
        resp_200.status_code = 200
        mock_get.side_effect = [resp_429, resp_200]

        response = _request_with_retries(
            "https://example.com", {}, {}, MagicMock()
        )
        assert response.status_code == 200
        assert mock_get.call_count == 2
        mock_sleep.assert_called_once_with(60)

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_respects_retry_after_header(
        self, mock_get: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """Uses the Retry-After header value for the sleep duration."""
        resp_429 = MagicMock()
        resp_429.status_code = 429
        resp_429.headers = {"Retry-After": "120"}
        resp_200 = MagicMock()
        resp_200.status_code = 200
        mock_get.side_effect = [resp_429, resp_200]

        _request_with_retries("https://example.com", {}, {}, MagicMock())
        mock_sleep.assert_called_once_with(120)

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_retries_on_503(
        self, mock_get: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """Retries after a 503 transient error and returns the success."""
        resp_503 = MagicMock()
        resp_503.status_code = 503
        resp_503.headers = {}
        resp_200 = MagicMock()
        resp_200.status_code = 200
        mock_get.side_effect = [resp_503, resp_200]

        response = _request_with_retries(
            "https://example.com", {}, {}, MagicMock()
        )
        assert response.status_code == 200
        assert mock_get.call_count == 2
        mock_sleep.assert_called_once_with(30)

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_returns_last_error_response_after_max_retries(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Returns the error response after exhausting all retries."""
        resp = MagicMock()
        resp.status_code = 429
        resp.headers = {}
        mock_get.return_value = resp

        response = _request_with_retries(
            "https://example.com", {}, {}, MagicMock()
        )
        assert response.status_code == 429
        assert mock_get.call_count == 3

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_raises_on_persistent_network_error(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Raises the last network exception after all retries are exhausted."""
        mock_get.side_effect = requests.exceptions.ConnectionError("refused")

        with pytest.raises(requests.exceptions.ConnectionError):
            _request_with_retries("https://example.com", {}, {}, MagicMock())
        assert mock_get.call_count == 3

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_recovers_after_network_error(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Returns successfully after recovering from a transient network error."""
        resp_200 = MagicMock()
        resp_200.status_code = 200
        mock_get.side_effect = [
            requests.exceptions.Timeout("timed out"),
            resp_200,
        ]

        response = _request_with_retries(
            "https://example.com", {}, {}, MagicMock()
        )
        assert response.status_code == 200
        assert mock_get.call_count == 2
