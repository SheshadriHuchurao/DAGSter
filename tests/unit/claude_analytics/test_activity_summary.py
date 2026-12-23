"""Unit tests for sharkninja.claude_analytics._api.fetch_activity_summary."""

import pathlib
from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.claude_analytics import _api, _constants


class TestFetchActivitySummary:
    """Tests for fetch_activity_summary - confirms one-day scope."""

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_sends_only_starting_date_no_ending_date(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Sends starting_date and omits ending_date so the API returns one day."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": [{"day": "x"}]}

        _api.fetch_activity_summary(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        params = mock_get.call_args[1]["params"]
        assert params == {"starting_date": "2026-01-15"}
        assert "ending_date" not in params

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_clears_existing_files(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Removes stale JSON files before downloading."""
        stale = tmp_path / "stale.json"
        stale.write_text("{}")
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": [{"day": "x"}]}

        _api.fetch_activity_summary(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert not stale.exists()

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_raises_on_http_error(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Propagates HTTP errors from the summaries endpoint."""
        mock_get.return_value.status_code = 401
        mock_get.return_value.raise_for_status.side_effect = (
            requests.HTTPError("401")
        )

        with pytest.raises(requests.HTTPError):
            _api.fetch_activity_summary(
                api_key="bad-key",
                date="2026-01-15",
                logger=MagicMock(),
                output_dir=tmp_path,
            )

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_hits_summaries_endpoint_once(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Calls the summaries endpoint exactly once - it is not paginated."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": [{"day": "x"}]}

        _api.fetch_activity_summary(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 1
        assert mock_get.call_args[0][0] == _constants.SUMMARIES_ENDPOINT
