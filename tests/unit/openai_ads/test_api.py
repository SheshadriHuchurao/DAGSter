"""Unit tests for the OpenAI Ads API client.

They pin the request contract: attribution, date range, pagination, and
error bodies.
"""

import datetime
import json
import logging
from typing import Any, Optional
from unittest import mock

import pytest
import requests
from requests import adapters

from sharkninja.openai_ads import _api, _constants

_SINCE = datetime.date(2026, 9, 1)
_UNTIL = datetime.date(2026, 10, 4)
_LOGGER = logging.getLogger(__name__)


def _api_response(
    status: int = 200, body: Optional[dict[str, Any]] = None, text: str = ""
) -> mock.MagicMock:
    """A mock requests.Response carrying a JSON body or an error text."""
    response = mock.MagicMock(
        status_code=status, text=text, url="https://api/x"
    )
    response.json.return_value = body
    return response


def _page(
    rows: list[dict[str, Any]], has_more: bool, last_id: Optional[str]
) -> mock.MagicMock:
    """One page of an insights listing."""
    return _api_response(
        body={"data": rows, "has_more": has_more, "last_id": last_id}
    )


class TestBuildSession:
    """Tests for the authenticated, retrying HTTP session."""

    def test_sends_bearer_auth_and_explicit_user_agent(self) -> None:
        """The key goes in the bearer header. The user agent is explicit."""
        session = _api.build_session("a-key")

        assert session.headers["Authorization"] == "Bearer a-key"
        assert session.headers["User-Agent"] == _constants.USER_AGENT

    def test_retries_throttling_and_server_errors_on_get(self) -> None:
        """429 and 5xx are retried, honoring Retry-After, for GETs only."""
        adapter = _api.build_session("a-key").get_adapter(
            _constants.API_BASE_URL
        )
        assert isinstance(adapter, adapters.HTTPAdapter)
        retries = adapter.max_retries

        assert retries.total == _constants.MAX_RETRIES
        assert {429, 500, 503} <= set(retries.status_forcelist or ())
        assert retries.allowed_methods == frozenset({"GET"})
        assert retries.respect_retry_after_header is True
        # The last response is returned so its error body can be raised.
        assert retries.raise_on_status is False


class TestFetchAdAccount:
    """Tests for the key-to-account lookup."""

    def test_returns_the_account_payload(self) -> None:
        """The account the key is scoped to comes back as a dict."""
        session = mock.MagicMock()
        session.get.return_value = _api_response(
            body={"id": "adacct_1", "timezone": "Europe/London"}
        )

        account = _api.fetch_ad_account(session)

        assert account["id"] == "adacct_1"
        assert session.get.call_args.args == (_constants.AD_ACCOUNT_ENDPOINT,)

    def test_error_body_survives_into_the_exception(self) -> None:
        """A rejected key raises with the API's explanation attached."""
        session = mock.MagicMock()
        session.get.return_value = _api_response(
            status=401, text='{"error": "invalid api key"}'
        )

        with pytest.raises(requests.HTTPError, match="invalid api key"):
            _api.fetch_ad_account(session)


class TestFetchAdInsights:
    """Tests for the paginated ad-level daily report."""

    def test_walks_pages_with_the_after_cursor(self) -> None:
        """Pages are followed by last_id until has_more is false."""
        session = mock.MagicMock()
        session.get.side_effect = [
            _page([{"ad_id": "ad_1"}], has_more=True, last_id="cursor-1"),
            _page([{"ad_id": "ad_2"}], has_more=False, last_id="cursor-2"),
        ]

        rows = _api.fetch_ad_insights(session, _SINCE, _UNTIL, _LOGGER)

        assert rows == [{"ad_id": "ad_1"}, {"ad_id": "ad_2"}]
        first, second = (
            call.kwargs["params"] for call in session.get.call_args_list
        )
        assert not any(name == "after" for name, _ in first)
        assert ("after", "cursor-1") in second

    def test_pins_the_report_shape_and_attribution(self) -> None:
        """Ad-level daily rows, every field, and fixed attribution settings."""
        session = mock.MagicMock()
        session.get.return_value = _page([], has_more=False, last_id=None)

        _api.fetch_ad_insights(session, _SINCE, _UNTIL, _LOGGER)

        params = session.get.call_args.kwargs["params"]
        single = {name: value for name, value in params if name != "fields[]"}
        assert single["aggregation_level"] == "ad"
        assert single["time_granularity"] == "daily"
        assert single["attribution_window_days"] == "30"
        assert single["view_through_attribution_window_days"] == "1"
        assert single["attribution_time_basis"] == "ad_event_time"
        assert single["includes[]"] == "zero_impression_items"
        assert single["limit"] == str(_constants.PAGE_SIZE)
        assert json.loads(single["time_ranges[]"]) == {
            "type": "date_range",
            "since": "2026-09-01",
            "until": "2026-10-04",
        }
        fields = [value for name, value in params if name == "fields[]"]
        assert fields == list(_constants.INSIGHT_FIELDS)

    def test_long_range_is_read_in_requests_of_at_most_365_days(self) -> None:
        """A backfill longer than one request's limit loses no day."""
        session = mock.MagicMock()
        session.get.side_effect = [
            _page([{"ad_id": "ad_1"}], has_more=False, last_id="cursor-1"),
            _page([{"ad_id": "ad_2"}], has_more=False, last_id="cursor-2"),
        ]

        rows = _api.fetch_ad_insights(
            session,
            datetime.date(2026, 4, 15),
            datetime.date(2027, 10, 4),
            _LOGGER,
        )

        assert rows == [{"ad_id": "ad_1"}, {"ad_id": "ad_2"}]
        ranges = []
        for call in session.get.call_args_list:
            params = dict(call.kwargs["params"])
            assert "after" not in params
            time_range = json.loads(params["time_ranges[]"])
            ranges.append(
                (
                    datetime.date.fromisoformat(time_range["since"]),
                    datetime.date.fromisoformat(time_range["until"]),
                )
            )
        assert ranges == [
            (datetime.date(2026, 4, 15), datetime.date(2027, 4, 14)),
            (datetime.date(2027, 4, 15), datetime.date(2027, 10, 4)),
        ]
        for since, until in ranges:
            assert (until - since).days + 1 <= _constants.MAX_REQUEST_DAYS

    @pytest.mark.parametrize(
        "last_ids",
        [
            ["cursor-1", None],
            ["cursor-1", "cursor-1"],
            # A cycle never repeats the previous cursor, only an earlier one.
            ["cursor-1", "cursor-2", "cursor-1"],
        ],
    )
    def test_raises_when_the_cursor_does_not_advance(
        self, last_ids: list[Optional[str]]
    ) -> None:
        """A stuck or cycling cursor fails the run instead of looping forever."""
        session = mock.MagicMock()
        session.get.side_effect = [
            _page([{"ad_id": f"ad_{index}"}], has_more=True, last_id=last_id)
            for index, last_id in enumerate(last_ids)
        ]

        with pytest.raises(RuntimeError, match="cursor did not advance"):
            _api.fetch_ad_insights(session, _SINCE, _UNTIL, _LOGGER)

        assert session.get.call_count == len(last_ids)

    def test_rejected_request_raises_with_the_error_body(self) -> None:
        """A 400 (for example an unknown field) names what was rejected."""
        session = mock.MagicMock()
        session.get.return_value = _api_response(
            status=400, text='{"error": "unknown field ad.bogus"}'
        )

        with pytest.raises(requests.HTTPError, match="ad.bogus"):
            _api.fetch_ad_insights(session, _SINCE, _UNTIL, _LOGGER)
