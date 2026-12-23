"""Unit tests for fetch_activity_feed in _api.

The Compliance Activity Feed (`/v1/compliance/activities`) is the per-event
source from which user dormancy is derived. It uses the same after_id/last_id
cursor scheme as workspace_keys, but additionally:

- windows a single UTC day via created_at.gte / created_at.lt, and
- sends x-api-key ONLY (no anthropic-version header) — the documented
  compliance examples omit it, unlike the Admin API endpoints.

It shares the combined has_more + last_id stop condition that guards against an
infinite loop when has_more is true but last_id is absent.
"""

import json
import pathlib
from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.claude_analytics import _api, _constants


class TestFetchActivityFeed:
    """Tests for fetch_activity_feed - Compliance API Activity Feed endpoint."""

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

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert not stale.exists()

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_output_filename_uses_activity_feed_prefix(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Output files are named activity_feed_page_<N>.json."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [{"id": "activity_1", "type": "claude_chat_created"}],
            "has_more": False,
        }

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        assert files[0].name == "activity_feed_page_1.json"

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_sends_api_key_without_version_header(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Sends x-api-key only — the Compliance API omits anthropic-version."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [],
            "has_more": False,
        }

        _api.fetch_activity_feed(
            api_key="sk-ant-admin-xxx",
            date="2026-06-21",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        headers = mock_get.call_args[1]["headers"]
        assert headers["x-api-key"] == "sk-ant-admin-xxx"
        assert "anthropic-version" not in headers

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_hits_activities_endpoint(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Calls ACTIVITIES_ENDPOINT, not any other endpoint."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [],
            "has_more": False,
        }

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_args[0][0] == _constants.ACTIVITIES_ENDPOINT

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_sends_one_day_created_at_window(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Filters to a single UTC day via created_at.gte / .lt and the page-size limit."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [],
            "has_more": False,
        }

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        params = mock_get.call_args[1]["params"]
        assert params["created_at.gte"] == "2026-06-21T00:00:00Z"
        assert params["created_at.lt"] == "2026-06-22T00:00:00Z"
        assert params["limit"] == _constants.ACTIVITY_FEED_PAGE_SIZE

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_first_page_has_no_after_id(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """First request omits after_id — the feed starts at the newest entry in the window."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [],
            "has_more": False,
        }

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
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
            "data": [{"id": "activity_1"}],
            "has_more": True,
            "last_id": "activity_1",
        }
        page2 = {
            "data": [{"id": "activity_2"}],
            "has_more": False,
            "last_id": "activity_2",
        }
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.side_effect = [page1, page2]

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 2
        second_call_params = mock_get.call_args_list[1][1]["params"]
        assert second_call_params["after_id"] == "activity_1"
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
            "data": [{"id": "activity_1"}],
            "has_more": False,
            "last_id": "activity_1",
        }

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 1

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_stops_and_warns_when_last_id_is_none_despite_has_more(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Stops AND warns if last_id is absent even when has_more is true.

        Without this guard the fetcher would re-request the first page forever.
        The warning surfaces that the day may be incompletely captured rather
        than silently truncated.
        """
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [{"id": "activity_1"}],
            "has_more": True,
            "last_id": None,
        }
        logger = MagicMock()

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=logger,
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 1
        logger.warning.assert_called_once()
        assert "last_id missing" in logger.warning.call_args[0][0]

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_stops_and_warns_when_cursor_does_not_advance(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Stops if the API returns the same last_id it was just given.

        A cursor that returns itself while has_more stays true would otherwise
        re-request the same page forever. The first page advances to "act_1";
        the second page echoes "act_1" back as last_id, so the loop must stop.
        """
        page1 = {
            "data": [{"id": "act_1"}],
            "has_more": True,
            "last_id": "act_1",
        }
        page2_stuck = {
            "data": [{"id": "act_1"}],
            "has_more": True,
            "last_id": "act_1",
        }
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.side_effect = [page1, page2_stuck]
        logger = MagicMock()

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=logger,
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 2
        logger.warning.assert_called_once()
        assert "did not advance" in logger.warning.call_args[0][0]

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_writes_rows_to_json_file(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Writes the flat data list directly to the JSON file."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [
                {"id": "activity_1", "type": "claude_chat_viewed"},
                {"id": "activity_2", "type": "claude_file_uploaded"},
            ],
            "has_more": False,
        }

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        with open(files[0], encoding="utf-8") as f:
            data = json.load(f)
        assert data == [
            {"id": "activity_1", "type": "claude_chat_viewed"},
            {"id": "activity_2", "type": "claude_file_uploaded"},
        ]

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_does_not_filter_by_activity_type(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Sends no activity_types[] filter, so every surface is captured.

        The feed must land chat, Claude Code, Cowork, browser, plugin, and any
        future surface. Omitting activity_types[] is what guarantees that —
        if a filter ever creeps in, surfaces would be silently dropped.
        """
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [],
            "has_more": False,
        }

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        params = mock_get.call_args[1]["params"]
        assert "activity_types[]" not in params
        assert "activity_types" not in params

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_lands_all_surfaces_verbatim(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Happy path: chat, Claude Code, Cowork, browser, and plugin events
        are all written through unchanged — none filtered out by type."""
        mixed = [
            {
                "id": "a1",
                "type": "claude_chat_created",
                "actor": {"type": "user_actor", "user_id": "u1"},
            },
            {
                "id": "a2",
                "type": "claude_code_session_started",
                "actor": {"type": "api_actor", "api_key_id": "k1"},
            },
            {
                "id": "a3",
                "type": "cowork_task_run",
                "actor": {"type": "user_actor", "user_id": "u2"},
            },
            {
                "id": "a4",
                "type": "browser_extension_action",
                "actor": {"type": "user_actor", "user_id": "u3"},
            },
            {
                "id": "a5",
                "type": "plugin_invoked",
                "actor": {"type": "user_actor", "user_id": "u4"},
            },
        ]
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": mixed,
            "has_more": False,
        }

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        written = json.loads(
            next(tmp_path.glob("*.json")).read_text(encoding="utf-8")
        )
        assert written == mixed
        assert {e["type"] for e in written} == {
            "claude_chat_created",
            "claude_code_session_started",
            "cowork_task_run",
            "browser_extension_action",
            "plugin_invoked",
        }

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_lands_unknown_types_and_odd_shapes_without_dropping(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Sad path: forward-compatibility. Unknown future types, non-user
        actors, and events missing type/actor are all landed verbatim — the
        raw VARIANT landing makes no assumptions about event shape, so nothing
        is dropped or coerced and no exception is raised."""
        odd = [
            {
                "id": "b1",
                "type": "some_future_unreleased_type_2027",
                "actor": {"type": "scim_directory_sync_actor"},
            },
            {
                "id": "b2",
                "type": "claude_code_tool_use",
                "actor": {"type": "api_actor", "api_key_id": "k9"},
            },
            {
                "id": "b3",
                "actor": {"type": "user_actor", "user_id": "u9"},
            },  # no "type"
            {"id": "b4", "type": "platform_event"},  # no "actor"
        ]
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": odd,
            "has_more": False,
        }

        _api.fetch_activity_feed(
            api_key="key",
            date="2026-06-21",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        written = json.loads(
            next(tmp_path.glob("*.json")).read_text(encoding="utf-8")
        )
        assert written == odd
        assert len(written) == 4

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_raises_and_logs_on_http_error(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Logs error details and re-raises on a 4xx response."""
        mock_get.return_value.status_code = 403
        mock_get.return_value.url = (
            "https://api.anthropic.com/v1/compliance/activities"
        )
        mock_get.return_value.text = '{"error": "missing scope"}'
        mock_get.return_value.raise_for_status.side_effect = (
            requests.HTTPError("403")
        )
        logger = MagicMock()

        with pytest.raises(requests.HTTPError):
            _api.fetch_activity_feed(
                api_key="bad-key",
                date="2026-06-21",
                logger=logger,
                output_dir=tmp_path,
            )

        logger.error.assert_called_once()
        call_args = logger.error.call_args[0]
        assert 403 in call_args or "403" in str(call_args)
