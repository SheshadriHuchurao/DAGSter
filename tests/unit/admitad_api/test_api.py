"""Unit tests for sharkninja.admitad_api._api."""

import json
import pathlib
from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.admitad_api import _api, _constants
from sharkninja.admitad_api._api import _fetch_page


class TestGetAccessToken:
    """Tests for get_access_token."""

    @patch("sharkninja.admitad_api._api.requests.post")
    def test_returns_token(self, mock_post: MagicMock) -> None:
        """Returns the access token from a successful response."""
        mock_post.return_value.json.return_value = {
            "access_token": "abc123",
            "token_type": "bearer",
            "expires_in": 604800,
        }
        token = _api.get_access_token("my_id", "my_secret")
        assert token == "abc123"
        mock_post.assert_called_once_with(
            _constants.TOKEN_URL,
            headers={
                "Authorization": "Basic bXlfaWQ6bXlfc2VjcmV0",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            data={
                "grant_type": "client_credentials",
                "client_id": "my_id",
                "scope": _constants.SCOPE,
            },
            timeout=30,
        )

    @patch("sharkninja.admitad_api._api.requests.post")
    def test_raises_on_missing_token(self, mock_post: MagicMock) -> None:
        """Raises RuntimeError when access_token is missing."""
        mock_post.return_value.json.return_value = {"error": "bad request"}
        with pytest.raises(RuntimeError, match="No access_token"):
            _api.get_access_token("id", "secret")

    @patch("sharkninja.admitad_api._api.requests.post")
    def test_raises_on_http_error(self, mock_post: MagicMock) -> None:
        """Raises on non-2xx HTTP status."""
        mock_post.return_value.raise_for_status.side_effect = (
            requests.HTTPError("401")
        )
        with pytest.raises(requests.HTTPError):
            _api.get_access_token("id", "secret")


class TestActionsFetchConfig:
    """Tests for ActionsFetchConfig dataclass."""

    def test_defaults(self) -> None:
        """Date fields default to empty strings."""
        config = _api.ActionsFetchConfig(access_token="tok", campaign_id="123")
        assert config.start_date == ""
        assert config.end_date == ""

    def test_with_dates(self) -> None:
        """Date fields can be set explicitly."""
        config = _api.ActionsFetchConfig(
            access_token="tok",
            campaign_id="123",
            start_date="01.01.2026",
            end_date="31.01.2026",
        )
        assert config.start_date == "01.01.2026"
        assert config.end_date == "31.01.2026"


class TestFetchActionsReport:
    """Tests for fetch_actions_report."""

    @patch("sharkninja.admitad_api._api.time.sleep")
    @patch("sharkninja.admitad_api._api.requests.get")
    def test_single_page(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Downloads a single page when count <= page size."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "results": [{"id": 1}, {"id": 2}],
            "_meta": {"count": 2, "limit": 500, "offset": 0},
        }
        config = _api.ActionsFetchConfig(access_token="tok", campaign_id="99")
        logger = MagicMock()
        result = _api.fetch_actions_report(config, logger, tmp_path)

        assert result == tmp_path
        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        with open(files[0], encoding="utf-8") as f:
            data = json.load(f)
        assert len(data) == 2

    @patch("sharkninja.admitad_api._api.time.sleep")
    @patch("sharkninja.admitad_api._api.requests.get")
    def test_multiple_pages(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Paginates when total count exceeds page size."""
        page1 = {
            "results": [{"id": i} for i in range(_constants.PAGE_SIZE)],
            "_meta": {
                "count": _constants.PAGE_SIZE + 3,
                "limit": _constants.PAGE_SIZE,
                "offset": 0,
            },
        }
        page2 = {
            "results": [{"id": 501}, {"id": 502}, {"id": 503}],
            "_meta": {
                "count": _constants.PAGE_SIZE + 3,
                "limit": _constants.PAGE_SIZE,
                "offset": _constants.PAGE_SIZE,
            },
        }
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.side_effect = [page1, page2]

        config = _api.ActionsFetchConfig(access_token="tok", campaign_id="99")
        logger = MagicMock()
        result = _api.fetch_actions_report(config, logger, tmp_path)

        assert result == tmp_path
        files = sorted(tmp_path.glob("*.json"))
        assert len(files) == 2

    @patch("sharkninja.admitad_api._api.time.sleep")
    @patch("sharkninja.admitad_api._api.requests.get")
    def test_clears_existing_files(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Removes existing JSON files before downloading."""
        old_file = tmp_path / "old.json"
        old_file.write_text("{}")
        assert old_file.exists()

        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "results": [],
            "_meta": {"count": 0, "limit": 500, "offset": 0},
        }
        config = _api.ActionsFetchConfig(access_token="tok", campaign_id="99")
        _api.fetch_actions_report(config, MagicMock(), tmp_path)

        assert not old_file.exists()

    @patch("sharkninja.admitad_api._api.time.sleep")
    @patch("sharkninja.admitad_api._api.requests.get")
    def test_empty_results(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Handles an API response with zero results."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "results": [],
            "_meta": {"count": 0, "limit": 500, "offset": 0},
        }
        config = _api.ActionsFetchConfig(access_token="tok", campaign_id="99")
        logger = MagicMock()
        result = _api.fetch_actions_report(config, logger, tmp_path)
        assert result == tmp_path
        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1


class TestFetchPage:
    """Tests for _fetch_page."""

    @patch("sharkninja.admitad_api._api.requests.get")
    def test_builds_correct_url(self, mock_get: MagicMock) -> None:
        """Constructs the correct API URL with campaign ID."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"results": []}
        config = _api.ActionsFetchConfig(
            access_token="tok", campaign_id="144633"
        )
        _fetch_page(config, 0, MagicMock())

        call_args = mock_get.call_args
        assert "/advertiser/144633/statistics/actions/" in call_args[0][0]
        assert call_args[1]["headers"]["Authorization"] == "Bearer tok"

    @patch("sharkninja.admitad_api._api.requests.get")
    def test_includes_dates_when_set(self, mock_get: MagicMock) -> None:
        """Includes date params when config has dates."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"results": []}
        config = _api.ActionsFetchConfig(
            access_token="tok",
            campaign_id="99",
            start_date="01.03.2026",
            end_date="18.03.2026",
        )
        _fetch_page(config, 0, MagicMock())
        params = mock_get.call_args[1]["params"]
        assert params["start_date"] == "01.03.2026"
        assert params["end_date"] == "18.03.2026"

    @patch("sharkninja.admitad_api._api.requests.get")
    def test_omits_dates_when_empty(self, mock_get: MagicMock) -> None:
        """Omits date params when config has no dates."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"results": []}
        config = _api.ActionsFetchConfig(access_token="tok", campaign_id="99")
        _fetch_page(config, 0, MagicMock())
        params = mock_get.call_args[1]["params"]
        assert "start_date" not in params
        assert "end_date" not in params

    @patch("sharkninja.admitad_api._api.time.sleep")
    @patch("sharkninja.admitad_api._api.requests.get")
    def test_retries_on_503(
        self, mock_get: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """Retries once after a 503 rate limit response."""
        response_503 = MagicMock()
        response_503.status_code = 503
        response_200 = MagicMock()
        response_200.status_code = 200
        response_200.json.return_value = {"results": [{"id": 1}]}
        mock_get.side_effect = [response_503, response_200]

        config = _api.ActionsFetchConfig(access_token="tok", campaign_id="99")
        result = _fetch_page(config, 0, MagicMock())
        assert result == {"results": [{"id": 1}]}
        assert mock_get.call_count == 2
        mock_sleep.assert_called_once_with(60)

    @patch("sharkninja.admitad_api._api.requests.get")
    def test_raises_on_http_error(self, mock_get: MagicMock) -> None:
        """Raises on non-503 error responses."""
        mock_get.return_value.status_code = 401
        mock_get.return_value.raise_for_status.side_effect = (
            requests.HTTPError("401")
        )
        config = _api.ActionsFetchConfig(access_token="tok", campaign_id="99")
        with pytest.raises(requests.HTTPError):
            _fetch_page(config, 0, MagicMock())
