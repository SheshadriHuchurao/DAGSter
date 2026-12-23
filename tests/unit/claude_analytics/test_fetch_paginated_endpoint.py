"""Unit tests for sharkninja.claude_analytics._api.fetch_paginated_endpoint."""

import json
import pathlib
from unittest.mock import MagicMock, patch

from sharkninja.claude_analytics import _api


class TestFetchPaginatedEndpoint:
    """Tests for fetch_paginated_endpoint."""

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_single_page(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Downloads a single page when there is no next_page token."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [{"user": "a"}, {"user": "b"}],
        }
        config = _api.PaginatedFetchConfig(
            api_key="key",
            endpoint_url="https://api.example.com/users",
            date="2026-01-01",
            file_prefix="user_activity",
        )
        logger = MagicMock()
        result = _api.fetch_paginated_endpoint(config, logger, tmp_path)

        assert result == tmp_path
        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        with open(files[0], encoding="utf-8") as f:
            data = json.load(f)
        assert len(data) == 2

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_multiple_pages(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Paginates when a next_page token is present."""
        page1 = {
            "data": [{"user": f"u{i}"} for i in range(5)],
            "next_page": "token_abc",
        }
        page2 = {
            "data": [{"user": "u5"}, {"user": "u6"}],
        }
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.side_effect = [page1, page2]

        config = _api.PaginatedFetchConfig(
            api_key="key",
            endpoint_url="https://api.example.com/users",
            date="2026-01-01",
            file_prefix="user_activity",
        )
        result = _api.fetch_paginated_endpoint(config, MagicMock(), tmp_path)

        assert result == tmp_path
        files = sorted(tmp_path.glob("*.json"))
        assert len(files) == 2

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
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
        mock_get.return_value.json.return_value = {"data": []}
        config = _api.PaginatedFetchConfig(
            api_key="key",
            endpoint_url="https://api.example.com/users",
            date="2026-01-01",
            file_prefix="user_activity",
        )
        _api.fetch_paginated_endpoint(config, MagicMock(), tmp_path)

        assert not old_file.exists()

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_empty_results(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Writes an empty JSON file when the API returns no records."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}
        config = _api.PaginatedFetchConfig(
            api_key="key",
            endpoint_url="https://api.example.com/users",
            date="2026-01-01",
            file_prefix="user_activity",
        )
        result = _api.fetch_paginated_endpoint(config, MagicMock(), tmp_path)

        assert result == tmp_path
        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        with open(files[0], encoding="utf-8") as f:
            data = json.load(f)
        assert data == []
