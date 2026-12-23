"""Unit tests for the time-bucketed report fetchers in _api.

Covers fetch_usage_report and fetch_cost_report, which share the one-day-window
request shape and bucket.results flattening but differ in auth, params, and
pagination contract.
"""

import json
import pathlib
from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.claude_analytics import _api, _constants


class TestFetchUsageReport:
    """Tests for fetch_usage_report - confirms one-day window."""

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
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert not stale.exists()

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_output_filename_uses_usage_report_prefix(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Output files are named usage_report_page_<N>.json."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        assert files[0].name == "usage_report_page_1.json"

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_window_is_exactly_one_day(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """starting_at and ending_at are exactly 24h apart, anchored at partition midnight UTC."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        params = mock_get.call_args[1]["params"]
        assert params["starting_at"] == "2026-01-15T00:00:00Z"
        assert params["ending_at"] == "2026-01-16T00:00:00Z"

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_window_rolls_across_month_boundary(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """End-of-month partition rolls cleanly into the next month, still exactly one day."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_usage_report(
            api_key="key",
            date="2026-01-31",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        params = mock_get.call_args[1]["params"]
        assert params["starting_at"] == "2026-01-31T00:00:00Z"
        assert params["ending_at"] == "2026-02-01T00:00:00Z"

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_sends_required_group_by(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Always groups by product, model, context_window, and inference_geo."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        params = mock_get.call_args[1]["params"]
        assert params["group_by[]"] == [
            "product",
            "model",
            "context_window",
            "inference_geo",
        ]

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_flattens_bucket_results(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Writes the flattened rows from bucket.results, not the raw buckets."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [
                {
                    "starting_at": "2026-01-15T00:00:00Z",
                    "ending_at": "2026-01-16T00:00:00Z",
                    "results": [
                        {"model": "claude-opus", "tokens": 100},
                        {"model": "claude-sonnet", "tokens": 50},
                    ],
                }
            ]
        }

        _api.fetch_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        with open(files[0], encoding="utf-8") as f:
            data = json.load(f)
        assert data == [
            {"model": "claude-opus", "tokens": 100},
            {"model": "claude-sonnet", "tokens": 50},
        ]

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_paginates_when_next_page_present(
        self,
        mock_get: MagicMock,
        mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Follows next_page token across multiple pages until exhausted."""
        page1 = {
            "data": [{"results": [{"model": "claude-opus", "tokens": 10}]}],
            "next_page": "cursor_abc",
        }
        page2 = {
            "data": [{"results": [{"model": "claude-sonnet", "tokens": 5}]}],
            "next_page": None,
        }
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.side_effect = [page1, page2]

        _api.fetch_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 2
        assert mock_get.call_args[1]["params"]["page"] == "cursor_abc"
        assert len(list(tmp_path.glob("*.json"))) == 2
        mock_sleep.assert_called_once_with(0.2)

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_empty_page_does_not_halt_pagination(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """A zero-row page followed by a populated one still fetches the later page.

        next_page is the sole stop signal: a mid-stream page with no result
        rows must not short-circuit pagination, otherwise every page after it
        would be silently dropped.
        """
        page1 = {
            "data": [{"results": []}],
            "next_page": "cursor_abc",
        }
        page2 = {
            "data": [{"results": [{"model": "claude-opus", "tokens": 7}]}],
            "next_page": None,
        }
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.side_effect = [page1, page2]

        _api.fetch_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 2
        assert mock_get.call_args[1]["params"]["page"] == "cursor_abc"
        assert len(list(tmp_path.glob("*.json"))) == 2
        with open(
            tmp_path / "usage_report_page_2.json", encoding="utf-8"
        ) as f:
            assert json.load(f) == [{"model": "claude-opus", "tokens": 7}]

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_raises_and_logs_on_http_error(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Logs the error details and then re-raises on a 4xx response."""
        mock_get.return_value.status_code = 403
        mock_get.return_value.url = "https://api.anthropic.com/test"
        mock_get.return_value.text = '{"error": "forbidden"}'
        mock_get.return_value.raise_for_status.side_effect = (
            requests.HTTPError("403")
        )
        logger = MagicMock()

        with pytest.raises(requests.HTTPError):
            _api.fetch_usage_report(
                api_key="key",
                date="2026-01-15",
                logger=logger,
                output_dir=tmp_path,
            )

        logger.error.assert_called_once()
        call_args = logger.error.call_args[0]
        assert 403 in call_args or "403" in str(call_args)

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_empty_results_within_bucket(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Writes an empty JSON file when the bucket contains no result rows."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [
                {
                    "starting_at": "2026-01-15T00:00:00Z",
                    "ending_at": "2026-01-16T00:00:00Z",
                    "results": [],
                }
            ]
        }

        _api.fetch_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        with open(files[0], encoding="utf-8") as f:
            assert json.load(f) == []

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_missing_data_key_treated_as_empty(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Handles a malformed response with no 'data' key without crashing."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {}

        _api.fetch_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        with open(files[0], encoding="utf-8") as f:
            assert json.load(f) == []


class TestFetchCostReport:
    """Tests for fetch_cost_report - Admin API cost endpoint."""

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
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_cost_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert not stale.exists()

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_output_filename_uses_cost_report_prefix(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Output files are named cost_report_page_<N>.json."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_cost_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        assert files[0].name == "cost_report_page_1.json"

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_window_is_exactly_one_day(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """starting_at and ending_at are exactly 24h apart, anchored at midnight UTC."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_cost_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        params = mock_get.call_args[1]["params"]
        assert params["starting_at"] == "2026-01-15T00:00:00Z"
        assert params["ending_at"] == "2026-01-16T00:00:00Z"

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_sends_bucket_width_and_group_by(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Requests daily buckets grouped by workspace_id, description."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_cost_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        params = mock_get.call_args[1]["params"]
        assert params["bucket_width"] == "1d"
        assert params["group_by[]"] == ["workspace_id", "description"]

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
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_cost_report(
            api_key="sk-ant-admin-xxx",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        headers = mock_get.call_args[1]["headers"]
        assert headers["x-api-key"] == "sk-ant-admin-xxx"
        assert headers["anthropic-version"] == _constants.ANTHROPIC_VERSION

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_flattens_bucket_results(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Writes the flattened rows from bucket.results, not the raw buckets."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [
                {
                    "starting_at": "2026-01-15T00:00:00Z",
                    "ending_at": "2026-01-16T00:00:00Z",
                    "results": [
                        {"model": "claude-opus", "amount": "1.50"},
                        {"model": "claude-sonnet", "amount": "0.75"},
                    ],
                }
            ],
            "has_more": False,
        }

        _api.fetch_cost_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        with open(files[0], encoding="utf-8") as f:
            data = json.load(f)
        assert data == [
            {"model": "claude-opus", "amount": "1.50"},
            {"model": "claude-sonnet", "amount": "0.75"},
        ]

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_stops_when_has_more_false(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Does not paginate when has_more is false even if next_page is present."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [{"results": [{"amount": "1.00"}]}],
            "has_more": False,
            "next_page": "ignored_token",
        }

        _api.fetch_cost_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 1
        assert len(list(tmp_path.glob("*.json"))) == 1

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
            _api.fetch_cost_report(
                api_key="bad-key",
                date="2026-01-15",
                logger=logger,
                output_dir=tmp_path,
            )

        logger.error.assert_called_once()
        call_args = logger.error.call_args[0]
        assert 401 in call_args or "401" in str(call_args)

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_empty_results_within_bucket(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Writes an empty JSON file when the bucket contains no result rows."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [{"results": []}],
            "has_more": False,
        }

        _api.fetch_cost_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        with open(files[0], encoding="utf-8") as f:
            assert json.load(f) == []

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_paginates_when_has_more_true(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Follows next_page while has_more is true, then stops."""
        page1 = {
            "data": [{"results": [{"amount": "1.00"}]}],
            "has_more": True,
            "next_page": "token_abc",
        }
        page2 = {
            "data": [{"results": [{"amount": "2.00"}]}],
            "has_more": False,
        }
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.side_effect = [page1, page2]

        _api.fetch_cost_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 2
        assert mock_get.call_args[1]["params"]["page"] == "token_abc"
        assert len(list(tmp_path.glob("*.json"))) == 2

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_empty_page_does_not_halt_pagination(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """A zero-row page with has_more=true still advances to the next page.

        A mid-stream page with no result rows must not short-circuit
        pagination; the Admin API's has_more flag, surfaced via next_page, is
        the sole stop signal, so later populated pages are not dropped.
        """
        page1 = {
            "data": [{"results": []}],
            "has_more": True,
            "next_page": "token_abc",
        }
        page2 = {
            "data": [{"results": [{"amount": "3.00"}]}],
            "has_more": False,
        }
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.side_effect = [page1, page2]

        _api.fetch_cost_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 2
        assert mock_get.call_args[1]["params"]["page"] == "token_abc"
        assert len(list(tmp_path.glob("*.json"))) == 2
        with open(tmp_path / "cost_report_page_2.json", encoding="utf-8") as f:
            assert json.load(f) == [{"amount": "3.00"}]


class TestFetchMessagesUsageReport:
    """Tests for fetch_messages_usage_report - Admin API per-user token endpoint."""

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
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_messages_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert not stale.exists()

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_output_filename_uses_messages_usage_report_prefix(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Output files are named messages_usage_report_page_<N>.json."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_messages_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        assert files[0].name == "messages_usage_report_page_1.json"

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_window_is_exactly_one_day(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """starting_at and ending_at are exactly 24h apart, anchored at midnight UTC."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_messages_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        params = mock_get.call_args[1]["params"]
        assert params["starting_at"] == "2026-01-15T00:00:00Z"
        assert params["ending_at"] == "2026-01-16T00:00:00Z"

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_sends_bucket_width_and_group_by(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Requests daily buckets grouped by account_id, api_key_id, service_account_id, model."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_messages_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        params = mock_get.call_args[1]["params"]
        assert params["bucket_width"] == "1d"
        assert params["group_by[]"] == [
            "account_id",
            "api_key_id",
            "service_account_id",
            "model",
        ]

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
        mock_get.return_value.json.return_value = {"data": []}

        _api.fetch_messages_usage_report(
            api_key="sk-ant-admin-xxx",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        headers = mock_get.call_args[1]["headers"]
        assert headers["x-api-key"] == "sk-ant-admin-xxx"
        assert headers["anthropic-version"] == _constants.ANTHROPIC_VERSION

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_flattens_bucket_results(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Writes the flattened rows from bucket.results, not the raw buckets."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [
                {
                    "results": [
                        {
                            "account_id": "user-1",
                            "model": "claude-sonnet",
                            "output_tokens": 200,
                        },
                        {
                            "account_id": "user-2",
                            "model": "claude-haiku",
                            "output_tokens": 50,
                        },
                    ]
                }
            ],
            "has_more": False,
        }

        _api.fetch_messages_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        files = list(tmp_path.glob("*.json"))
        assert len(files) == 1
        with open(files[0], encoding="utf-8") as f:
            data = json.load(f)
        assert data == [
            {
                "account_id": "user-1",
                "model": "claude-sonnet",
                "output_tokens": 200,
            },
            {
                "account_id": "user-2",
                "model": "claude-haiku",
                "output_tokens": 50,
            },
        ]

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_stops_when_has_more_false(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Does not paginate when has_more is false even if next_page is present."""
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "data": [{"results": [{"output_tokens": 100}]}],
            "has_more": False,
            "next_page": "ignored_token",
        }

        _api.fetch_messages_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 1

    @patch("sharkninja.claude_analytics._api.time.sleep")
    @patch("sharkninja.claude_analytics._api.requests.get")
    def test_paginates_when_has_more_true(
        self,
        mock_get: MagicMock,
        _mock_sleep: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """Follows next_page while has_more is true, then stops."""
        page1 = {
            "data": [{"results": [{"account_id": "u1", "output_tokens": 10}]}],
            "has_more": True,
            "next_page": "token_abc",
        }
        page2 = {
            "data": [{"results": [{"account_id": "u2", "output_tokens": 5}]}],
            "has_more": False,
        }
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.side_effect = [page1, page2]

        _api.fetch_messages_usage_report(
            api_key="key",
            date="2026-01-15",
            logger=MagicMock(),
            output_dir=tmp_path,
        )

        assert mock_get.call_count == 2
        assert mock_get.call_args[1]["params"]["page"] == "token_abc"
        assert len(list(tmp_path.glob("*.json"))) == 2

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
        mock_get.return_value.url = "https://api.anthropic.com/test"
        mock_get.return_value.text = '{"error": "forbidden"}'
        mock_get.return_value.raise_for_status.side_effect = (
            requests.HTTPError("403")
        )
        logger = MagicMock()

        with pytest.raises(requests.HTTPError):
            _api.fetch_messages_usage_report(
                api_key="bad-key",
                date="2026-01-15",
                logger=logger,
                output_dir=tmp_path,
            )

        logger.error.assert_called_once()
        call_args = logger.error.call_args[0]
        assert 403 in call_args or "403" in str(call_args)
