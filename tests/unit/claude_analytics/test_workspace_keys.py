"""Unit tests for fetch_workspace_keys in _api.

The workspace keys endpoint uses a different cursor scheme (after_id / last_id)
from all other Claude Analytics endpoints, has no date parameter, and uses a
combined has_more + last_id stop condition to prevent an infinite loop if
has_more is true but last_id is absent.
"""

import json
import pathlib
from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.claude_analytics import _api, _constants


class TestFetchWorkspaceKeys:
    """Tests for fetch_workspace_keys - Admin API org key list endpoint."""

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_clears_existing_files(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Removes stale JSON files before downloading so re-runs are clean."""
        stale = tmp_path / "stale.json"
        stale.write_text("{}")
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [],
            "has_more": False,
        }

        _api.fetch_workspace_keys(
            api_key="key",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert not stale.exists()

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_output_filename_uses_workspace_keys_prefix(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Output files are named workspace_keys_page_<N>.json."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [{"id": "key-1", "name": "prod"}],
            "has_more": False,
        }

        _api.fetch_workspace_keys(
            api_key="key",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        assert files[0].name == "workspace_keys_page_1.json"

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_sends_admin_key_and_version_header(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Sends the Admin key and the anthropic-version header."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [],
            "has_more": False,
        }

        _api.fetch_workspace_keys(
            api_key="sk-ant-admin-xxx",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        headers = mock_get.call_args[1]["headers"]
        assert headers["x-api-key"] == "sk-ant-admin-xxx"
        assert headers["anthropic-version"] == _constants.ANTHROPIC_VERSION

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_hits_workspace_keys_endpoint(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Calls WORKSPACE_KEYS_ENDPOINT, not any other endpoint."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [],
            "has_more": False,
        }

        _api.fetch_workspace_keys(
            api_key="key",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_args[0][0] == _constants.WORKSPACE_KEYS_ENDPOINT

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_first_page_has_no_after_id(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """First request does not include after_id — the endpoint starts from the beginning."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [],
            "has_more": False,
        }

        _api.fetch_workspace_keys(
            api_key="key",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        params = mock_get.call_args[1]["params"]
        assert "after_id" not in params

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_paginates_using_last_id_as_after_id(
        self,
        mock_get: MagicMock,
        mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Passes the previous page's last_id as after_id to advance the cursor."""
        page1 = {
            "data": [{"id": "key-1", "name": "prod"}],
            "has_more": True,
            "last_id": "key-1",
        }
        page2 = {
            "data": [{"id": "key-2", "name": "dev"}],
            "has_more": False,
            "last_id": "key-2",
        }
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.side_effect = [page1, page2]

        _api.fetch_workspace_keys(
            api_key="key",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 2
        second_call_params = mock_get.call_args_list[1][1]["params"]
        assert second_call_params["after_id"] == "key-1"
        assert len(list(tmp_path.glob("*.json"))) == 2
        mock_sleep.assert_called_once_with(0.2)

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_stops_when_has_more_false(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Stops after the first page when has_more is false."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [{"id": "key-1"}],
            "has_more": False,
            "last_id": "key-1",
        }

        _api.fetch_workspace_keys(
            api_key="key",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 1

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_stops_when_last_id_is_none_despite_has_more(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Stops if last_id is absent even when has_more is true.

        If the API sets has_more=true but omits last_id, advancing the cursor
        is impossible. Without this guard the fetcher would re-request the
        first page forever.
        """
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [{"id": "key-1"}],
            "has_more": True,
            "last_id": None,
        }

        _api.fetch_workspace_keys(
            api_key="key",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 1

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_writes_rows_to_json_file(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Writes the flat data list (not buckets) directly to the JSON file."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [
                {"id": "key-1", "name": "production"},
                {"id": "key-2", "name": "staging"},
            ],
            "has_more": False,
        }

        _api.fetch_workspace_keys(
            api_key="key",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        with open(files[0], encoding="utf-8") as f:
            data = json.load(f)
        assert data == [
            {"id": "key-1", "name": "production"},
            {"id": "key-2", "name": "staging"},
        ]

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_raises_and_logs_on_http_error(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Logs error details and re-raises on a 4xx response."""
        mock_get.return_value.status_code = 401
        mock_get.return_value.url = "https://api.anthropic.com/test"
        mock_get.return_value.text = '{"error": "unauthorized"}'
        mock_get.return_value.raise_for_status.side_effect = (
            requests.HTTPError("401")
        )
        logger = MagicMock()

        with pytest.raises(requests.HTTPError):
            _api.fetch_workspace_keys(
                api_key="bad-key",
                logger=logger,
                output_dir=tmp_path,
            )

        logger.error.assert_called_once()
        call_args = logger.error.call_args[0]
        assert 401 in call_args or "401" in str(call_args)
