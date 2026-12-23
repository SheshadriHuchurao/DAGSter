"""Unit tests for the CreatorIQ API client."""

import datetime
import email.utils
import pathlib
import re
from typing import Any, Optional
from unittest import mock

import pytest
import requests

from sharkninja.creator_iq import _api, _constants

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_LOGGER = mock.MagicMock()


def _response(
    payload: Any, status: int = 200, headers: Optional[dict[str, str]] = None
) -> mock.MagicMock:
    """A mock requests.Response with the given JSON body."""
    response = mock.MagicMock()
    response.status_code = status
    response.json.return_value = payload
    response.text = str(payload)
    response.headers = headers or {}
    if status >= 400:
        response.raise_for_status.side_effect = requests.HTTPError(str(status))
    return response


@pytest.fixture(autouse=True, name="no_sleep")
def _no_sleep() -> Any:
    """Stops retries and the rate limiter from sleeping."""
    with mock.patch.object(_api.time, "sleep") as mock_sleep:
        yield mock_sleep


class TestGetOnly:
    """The key can write to CreatorIQ, so the client must only read."""

    def test_client_never_sends_a_write_request(self) -> None:
        """No call to a write method appears anywhere in the client."""
        source = pathlib.Path(_api.__file__).read_text(encoding="utf-8")
        pattern = r"requests\.(post|put|patch|delete|request)\b"
        assert not re.search(pattern, source)


class TestGet:
    """Tests for the single-request helper."""

    @mock.patch.object(_api.requests, "get")
    def test_sends_the_api_key_header(self, mock_get: mock.MagicMock) -> None:
        """The key travels in the x-api-key header."""
        mock_get.return_value = _response({"ok": True})

        body = _api.get("secret", "/path", {"a": 1}, _LOGGER)

        assert body == {"ok": True}
        _, kwargs = mock_get.call_args
        assert kwargs["headers"][_constants.API_KEY_HEADER] == "secret"
        assert kwargs["params"] == {"a": 1}
        assert mock_get.call_args.args[0].endswith("/path")

    @mock.patch.object(_api.requests, "get")
    def test_retries_a_429_then_succeeds(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A rate-limit answer is retried."""
        mock_get.side_effect = [_response({}, 429), _response({"ok": 1})]

        assert _api.get("k", "/p", {}, _LOGGER) == {"ok": 1}
        assert mock_get.call_count == 2

    @mock.patch.object(_api.requests, "get")
    def test_retries_a_connection_error(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A dropped connection is retried."""
        mock_get.side_effect = [
            requests.ConnectionError("reset"),
            _response({"ok": 1}),
        ]

        assert _api.get("k", "/p", {}, _LOGGER) == {"ok": 1}

    @mock.patch.object(_api.requests, "get")
    def test_honours_retry_after(
        self, mock_get: mock.MagicMock, no_sleep: mock.MagicMock
    ) -> None:
        """The wait follows the Retry-After header when the API sends one."""
        mock_get.side_effect = [
            _response({}, 503, {"Retry-After": "7"}),
            _response({"ok": 1}),
        ]

        _api.get("k", "/p", {}, _LOGGER)

        assert 7 in [call.args[0] for call in no_sleep.call_args_list]

    @mock.patch.object(_api.requests, "get")
    def test_honours_a_retry_after_date(
        self, mock_get: mock.MagicMock, no_sleep: mock.MagicMock
    ) -> None:
        """Retry-After can also be an HTTP date, 30 seconds ahead here."""
        later = datetime.datetime.now(datetime.timezone.utc) + (
            datetime.timedelta(seconds=30)
        )
        header = email.utils.format_datetime(later, usegmt=True)
        mock_get.side_effect = [
            _response({}, 503, {"Retry-After": header}),
            _response({"ok": 1}),
        ]

        _api.get("k", "/p", {}, _LOGGER)

        waits = [call.args[0] for call in no_sleep.call_args_list]
        assert any(25 <= wait <= 30 for wait in waits)

    @mock.patch.object(_api.requests, "get")
    def test_an_unreadable_retry_after_uses_the_backoff(
        self, mock_get: mock.MagicMock, no_sleep: mock.MagicMock
    ) -> None:
        """A header that is neither seconds nor a date falls back to 2s."""
        mock_get.side_effect = [
            _response({}, 503, {"Retry-After": "soon"}),
            _response({"ok": 1}),
        ]

        _api.get("k", "/p", {}, _LOGGER)

        assert 2 in [call.args[0] for call in no_sleep.call_args_list]

    @mock.patch.object(_api.requests, "get")
    def test_caps_a_long_retry_after(
        self, mock_get: mock.MagicMock, no_sleep: mock.MagicMock
    ) -> None:
        """A very long Retry-After cannot stall the run."""
        mock_get.side_effect = [
            _response({}, 429, {"Retry-After": "3600"}),
            _response({"ok": 1}),
        ]

        _api.get("k", "/p", {}, _LOGGER)

        waits = [call.args[0] for call in no_sleep.call_args_list]
        assert _constants.RETRY_BACKOFF_CAP_SECONDS in waits
        assert 3600 not in waits

    @mock.patch.object(_api.requests, "get")
    def test_fails_after_the_last_retry(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Persistent 5xx answers end in an error naming the path."""
        mock_get.return_value = _response({}, 500)

        with pytest.raises(RuntimeError, match="status 500"):
            _api.get("k", "/p", {}, _LOGGER)
        assert mock_get.call_count == _constants.MAX_RETRIES

    @pytest.mark.parametrize("status", [401, 403])
    @mock.patch.object(_api.requests, "get")
    def test_a_rejected_key_fails_at_once(
        self, mock_get: mock.MagicMock, status: int
    ) -> None:
        """A bad key fails every call, so it is not retried."""
        mock_get.return_value = _response({}, status)

        with pytest.raises(_api.CreatorIQAuthError, match=f"status {status}"):
            _api.get("k", "/p", {}, _LOGGER)
        assert mock_get.call_count == 1

    @mock.patch.object(_api.requests, "get")
    def test_retries_a_passing_400(self, mock_get: mock.MagicMock) -> None:
        """CreatorIQ answers a passing server error with an Oops 400."""
        mock_get.side_effect = [
            _response(
                _error_body("Oops! Something went wrong. (trace_id 1)"), 400
            ),
            _response({"ok": 1}),
        ]

        assert _api.get("k", "/p", {}, _LOGGER) == {"ok": 1}
        assert mock_get.call_count == 2

    @mock.patch.object(_api.requests, "get")
    def test_a_wrong_params_400_fails_at_once(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Any other 400 is a bad request, so a retry cannot help."""
        mock_get.return_value = _response(
            _error_body('Maximum value of "size" is 1000'), 400
        )

        with pytest.raises(_api.CreatorIQError, match="Maximum value"):
            _api.get("k", "/p", {}, _LOGGER)
        assert mock_get.call_count == 1

    @mock.patch.object(_api.requests, "get")
    def test_other_client_errors_fail_at_once(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A 404 names the API message and is not retried."""
        mock_get.return_value = _response(_error_body("Not found"), 404)

        with pytest.raises(_api.CreatorIQError, match='404 "Not found"'):
            _api.get("k", "/p", {}, _LOGGER)
        assert mock_get.call_count == 1

    @mock.patch.object(_api.requests, "get")
    def test_the_retry_log_names_the_reason(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Support can see why a call was retried."""
        mock_get.side_effect = [_response({}, 503), _response({"ok": 1})]
        logger = mock.MagicMock()

        _api.get("k", "/p", {}, logger)

        assert "status 503" in logger.warning.call_args.args[2]

    @mock.patch.object(_api.requests, "get")
    def test_a_non_json_error_shows_the_raw_text(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A gateway error page is not JSON, so its text is shown."""
        response = _response({}, 404)
        response.json.side_effect = ValueError("not json")
        response.text = "Gateway page"
        mock_get.return_value = response

        with pytest.raises(_api.CreatorIQError, match="Gateway page"):
            _api.get("k", "/p", {}, _LOGGER)

    @mock.patch.object(_api.requests, "get")
    def test_retries_a_200_that_is_not_json(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A gateway page sent with a 200 is retried, not loaded."""
        page = _response({})
        page.json.side_effect = ValueError("not json")
        mock_get.side_effect = [page, _response({"ok": 1})]

        assert _api.get("k", "/p", {}, _LOGGER) == {"ok": 1}
        assert mock_get.call_count == 2

    @mock.patch.object(_api.requests, "get")
    def test_an_empty_list_body_is_an_empty_collection(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A campaign with no creators answers [], which means 0 records."""
        mock_get.return_value = _response([])

        assert _api.get("k", "/p", {}, _LOGGER) == {"total": 0}

    @mock.patch.object(_api.requests, "get")
    def test_raises_on_an_error_body(self, mock_get: mock.MagicMock) -> None:
        """A typed error in a 200 answer keeps the CreatorIQ message."""
        mock_get.return_value = _response(_error_body("Invalid page size"))

        with pytest.raises(
            RuntimeError, match='BadRequestHttpException.*"Invalid page size"'
        ):
            _api.get("k", "/p", {}, _LOGGER)

    @mock.patch.object(_api.requests, "get")
    def test_raises_on_a_non_object_body(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Every endpoint we read answers with a JSON object."""
        mock_get.return_value = _response([1, 2])

        with pytest.raises(RuntimeError, match="non-object"):
            _api.get("k", "/p", {}, _LOGGER)


class TestRateLimiter:
    """Tests for the shared request pacing."""

    def test_spaces_calls_evenly(self, no_sleep: mock.MagicMock) -> None:
        """The second call waits one interval after the first."""
        limiter = _api._RateLimiter(requests_per_second=4.0)
        with mock.patch.object(_api.time, "monotonic", return_value=100.0):
            limiter.acquire()
            limiter.acquire()

        assert no_sleep.call_args.args[0] == pytest.approx(0.25)

    def test_a_late_wake_does_not_shorten_the_next_gap(
        self, no_sleep: mock.MagicMock
    ) -> None:
        """The next slot counts from when the caller really woke."""
        limiter = _api._RateLimiter(requests_per_second=4.0)
        clock = [100.0, 100.0, 100.0, 100.9, 100.95, 100.95]
        with mock.patch.object(_api.time, "monotonic", side_effect=clock):
            for _ in range(3):
                limiter.acquire()

        waits = [call.args[0] for call in no_sleep.call_args_list]
        assert waits == [pytest.approx(0.25), pytest.approx(0.2)]

    def test_counts_every_request(self, no_sleep: mock.MagicMock) -> None:
        """Each call counts once, so a step can report its request count."""
        del no_sleep
        limiter = _api._RateLimiter(requests_per_second=4.0)
        for _ in range(3):
            limiter.acquire()

        assert limiter.requests_sent == 3


def _error_body(message: str) -> dict[str, Any]:
    """A CreatorIQ error answer."""
    return {
        "type": "BadRequestHttpException",
        "BadRequestHttpException": {"code": 400, "message": message},
    }


def _payments_page(end_cursor: str) -> dict[str, Any]:
    """A Payments page that says more pages follow."""
    return {
        "Data": [{"PayableID": end_cursor}],
        "Metadata": {
            "Pagination": {"HasNextPage": True, "EndCursor": end_cursor}
        },
    }


def _campaign_page(ids: list[int], total: int) -> dict[str, Any]:
    """One page of the campaigns collection."""
    return {
        "total": total,
        "CampaignCollection": [{"Campaign": {"CampaignId": i}} for i in ids],
    }


class TestFetchTable:
    """Tests for tables read as one collection."""

    @mock.patch.object(_api, "get")
    def test_walks_campaign_pages_to_the_total(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Pages are read until the reported total is collected."""
        mock_get.side_effect = [
            _campaign_page([1, 2], 3),
            _campaign_page([3], 3),
        ]

        records = _api.fetch_table(_constants.CAMPAIGNS, "k", _LOGGER)

        assert [r["CampaignId"] for r in records] == [1, 2, 3]
        assert mock_get.call_args_list[1].args[2] == {
            "page": 2,
            "size": _constants.CAMPAIGNS_PAGE_SIZE,
        }

    @mock.patch.object(_api, "get")
    def test_an_overlapping_page_does_not_end_the_walk(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A repeated row on page 2 still leads to page 3 and the last key."""
        mock_get.side_effect = [
            _campaign_page([1, 2], 4),
            _campaign_page([2, 3], 4),
            _campaign_page([4], 4),
        ]

        records = _api.fetch_table(_constants.CAMPAIGNS, "k", _LOGGER)

        assert {r["CampaignId"] for r in records} == {1, 2, 3, 4}
        assert mock_get.call_count == 3

    @mock.patch.object(_api, "get")
    def test_a_short_collection_fails(self, mock_get: mock.MagicMock) -> None:
        """Missing rows would be flagged deleted, so the fetch fails."""
        mock_get.side_effect = [_campaign_page([1], 5), _campaign_page([], 5)]

        with pytest.raises(RuntimeError, match="1 of 5"):
            _api.fetch_table(_constants.CAMPAIGNS, "k", _LOGGER)

    @mock.patch.object(_api, "get")
    def test_transactions_use_capitalised_page_params(
        self, mock_get: mock.MagicMock
    ) -> None:
        """The transactions endpoint names its paging params differently."""
        mock_get.return_value = {"count": 1, "data": [{"CiqTransactionId": 1}]}

        records = _api.fetch_table(_constants.TRANSACTIONS, "k", _LOGGER)

        assert records == [{"CiqTransactionId": 1}]
        assert mock_get.call_args.args[2] == {
            "Page": 1,
            "PageSize": _constants.TRANSACTIONS_PAGE_SIZE,
        }

    @mock.patch.object(_api, "get")
    def test_follows_the_payments_cursor(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Each page passes back the previous page's end cursor."""
        mock_get.side_effect = [
            {
                "Data": [{"PayableID": "a"}],
                "Metadata": {
                    "Pagination": {"HasNextPage": True, "EndCursor": "c1"}
                },
            },
            {
                "Data": [{"PayableID": "b"}],
                "Metadata": {"Pagination": {"HasNextPage": False}},
            },
        ]

        records = _api.fetch_table(_constants.PAYABLES, "k", _LOGGER)

        assert [r["PayableID"] for r in records] == ["a", "b"]
        assert "Cursor" not in mock_get.call_args_list[0].args[2]
        assert mock_get.call_args_list[1].args[2]["Cursor"] == "c1"

    @mock.patch.object(_api, "get")
    def test_a_repeated_cursor_fails(self, mock_get: mock.MagicMock) -> None:
        """A cursor that does not move would loop for ever."""
        page = {
            "Data": [{"PayoutID": "a"}],
            "Metadata": {
                "Pagination": {"HasNextPage": True, "EndCursor": "c"}
            },
        }
        mock_get.side_effect = [page, page]

        with pytest.raises(RuntimeError, match="no new page cursor"):
            _api.fetch_table(_constants.PAYOUTS, "k", _LOGGER)

    @mock.patch.object(_api, "get")
    def test_a_next_page_without_a_cursor_fails(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Stopping there would flag the unread payables as deleted."""
        mock_get.return_value = {
            "Data": [{"PayableID": "a"}],
            "Metadata": {"Pagination": {"HasNextPage": True}},
        }

        with pytest.raises(RuntimeError, match="no new page cursor"):
            _api.fetch_table(_constants.PAYABLES, "k", _LOGGER)

    @mock.patch.object(_api, "get")
    def test_a_cursor_cycle_fails(self, mock_get: mock.MagicMock) -> None:
        """A cursor seen before, even two pages back, would loop for ever."""
        mock_get.side_effect = [_payments_page("c1"), _payments_page("c2")] * 2

        with pytest.raises(RuntimeError, match="no new page cursor"):
            _api.fetch_table(_constants.PAYOUTS, "k", _LOGGER)

    @pytest.mark.parametrize(
        "second_page",
        [
            {"Metadata": {"Pagination": {"HasNextPage": False}}},
            {"Data": [{"PayableID": "b"}]},
            {"Data": [], "Metadata": {"Pagination": {"HasNextPage": "no"}}},
        ],
    )
    @mock.patch.object(_api, "get")
    def test_a_malformed_page_fails(
        self, mock_get: mock.MagicMock, second_page: dict[str, Any]
    ) -> None:
        """A page with no Data list or no HasNextPage flag is not the end."""
        mock_get.side_effect = [_payments_page("c1"), second_page]

        with pytest.raises(RuntimeError, match="malformed page"):
            _api.fetch_table(_constants.PAYABLES, "k", _LOGGER)

    @mock.patch.object(_api, "get")
    def test_unwraps_lookup_collections(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Divisions and brands sit under a wrapper key in each item."""
        mock_get.return_value = {
            "total": 1,
            "DivisionsCollection": [{"Division": {"Id": 1}}, {"type": "x"}],
        }

        records = _api.fetch_table(_constants.DIVISIONS, "k", _LOGGER)

        assert records == [{"Id": 1}]
        assert mock_get.call_args.args[2] == {}

    @mock.patch.object(_api, "get")
    def test_a_short_lookup_fails(self, mock_get: mock.MagicMock) -> None:
        """A lookup that reports more rows than it returns is not trusted."""
        mock_get.return_value = {
            "total": 2,
            "BrandCollection": [{"Brand": {"BrandId": 1}}],
        }

        with pytest.raises(RuntimeError, match="1 of 2"):
            _api.fetch_table(_constants.BRANDS, "k", _LOGGER)

    @mock.patch.object(_api, "get")
    def test_a_missing_total_fails(self, mock_get: mock.MagicMock) -> None:
        """A missing total must not read as zero, which looks complete."""
        mock_get.return_value = {"CampaignCollection": []}

        with pytest.raises(RuntimeError, match="has no total"):
            _api.fetch_table(_constants.CAMPAIGNS, "k", _LOGGER)

    @mock.patch.object(_api, "get")
    def test_repeated_rows_count_once(self, mock_get: mock.MagicMock) -> None:
        """A row repeated across pages cannot hide a skipped row."""
        mock_get.side_effect = [
            _campaign_page([1, 2], 3),
            _campaign_page([2], 3),
            _campaign_page([], 3),
        ]

        with pytest.raises(RuntimeError, match="2 of 3"):
            _api.fetch_table(_constants.CAMPAIGNS, "k", _LOGGER)


class TestFetchPerCampaign:
    """Tests for tables read one campaign at a time."""

    @mock.patch.object(_api, "get")
    def test_publishers_keep_campaign_settings(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Rows sit under numeric keys next to campaign-level settings."""
        mock_get.return_value = {
            "total": 1,
            "CampaignPublisher": {
                "0": {"PublisherId": 9},
                "IntegrationSettings": {"TrackingLevel": "x"},
            },
        }

        results = list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_PUBLISHERS, "k", ["7"], _LOGGER
            )
        )

        record = results[0].records[0]
        assert record["PublisherId"] == 9
        assert record[_constants.CAMPAIGN_ID_KEY] == "7"
        assert record[_constants.CAMPAIGN_CONTEXT_KEY] == {
            "IntegrationSettings": {"TrackingLevel": "x"}
        }
        assert mock_get.call_args.args[1].endswith("/campaign/7/publishers")

    @mock.patch.object(_api, "get")
    def test_a_campaign_with_no_profiles_is_complete(
        self, mock_get: mock.MagicMock
    ) -> None:
        """The [] answer for no creators is a complete, empty campaign."""
        mock_get.return_value = {"total": 0}

        results = list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_PUBLISHER_PROFILES, "k", ["7"], _LOGGER
            )
        )

        assert results[0].records == []
        assert results[0].complete is True

    @mock.patch.object(_api, "get")
    def test_an_href_only_profiles_answer_is_complete(
        self, mock_get: mock.MagicMock
    ) -> None:
        """publishersList answers only "href" for no creators: 0 records."""
        mock_get.return_value = {"href": "https://x/publishersList"}

        results = list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_PUBLISHER_PROFILES, "k", ["7"], _LOGGER
            )
        )

        assert results[0].records == []
        assert results[0].complete is True

    @mock.patch.object(_api, "get")
    def test_an_href_only_answer_fails_other_endpoints(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Only publishersList reads "href" alone as empty."""
        mock_get.return_value = {"href": "https://x/publishers"}

        results = list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_PUBLISHERS, "k", ["7"], mock.MagicMock()
            )
        )

        assert results[0].complete is False

    @mock.patch.object(_api, "get")
    def test_an_empty_object_leaves_the_campaign_incomplete(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A bare {} is not the [] answer, so nothing is flagged deleted."""
        mock_get.return_value = {}

        results = list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_PUBLISHER_PROFILES,
                "k",
                ["7"],
                mock.MagicMock(),
            )
        )

        assert results[0].complete is False
        assert not results[0].records

    @mock.patch.object(_api, "get")
    def test_an_empty_later_page_keeps_the_total(
        self, mock_get: mock.MagicMock
    ) -> None:
        """An empty page 2 must not make a short campaign look complete."""
        page = {
            "total": 3,
            "PublisherCollection": [{"Publisher": {"PublisherId": 1}}],
        }
        mock_get.side_effect = [page, {"total": 0}, page, {"total": 0}]

        results = list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_PUBLISHER_PROFILES, "k", ["7"], _LOGGER
            )
        )

        assert results[0].complete is False
        assert (results[0].found, results[0].total) == (1, 3)

    @mock.patch.object(_api, "get")
    def test_profiles_drop_contact_fields(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Contact details never reach S3."""
        profile: dict[str, Any] = {
            field: "x" for field in _constants.CONTACT_FIELDS
        }
        profile |= {"PublisherId": 1, "PublisherName": "n", "Country": "US"}
        mock_get.return_value = {
            "total": 1,
            "PublisherCollection": [{"Publisher": profile}],
        }

        results = list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_PUBLISHER_PROFILES, "k", ["7"], _LOGGER
            )
        )

        record = results[0].records[0]
        assert not _constants.CONTACT_FIELDS & record.keys()
        assert record["PublisherName"] == "n"
        assert record["Country"] == "US"

    @mock.patch.object(_api, "get")
    def test_profiles_are_read_in_creator_order(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Unordered pages overlap, so profiles are ordered by creator."""
        mock_get.return_value = {}

        list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_PUBLISHER_PROFILES, "k", ["7"], _LOGGER
            )
        )

        assert mock_get.call_args.args[2]["order"] == "PublisherId"

    @mock.patch.object(_api, "get")
    def test_a_short_campaign_is_read_again(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A second read that comes back whole counts as complete."""
        mock_get.side_effect = [
            _activity_page([], total=2),
            _activity_page([{"Id": 1}, {"Id": 2}], total=2),
        ]

        results = list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_ACTIVITY, "k", ["7"], _LOGGER
            )
        )

        assert results[0].complete is True
        assert len(results[0].records) == 2

    @mock.patch.object(_api, "get")
    def test_an_empty_second_read_keeps_the_campaign_short(
        self, mock_get: mock.MagicMock
    ) -> None:
        """An empty retry cannot reset the total and make it look complete."""
        mock_get.side_effect = [
            {"total": 3, "PublisherCollection": [_profile(1)]},
            {"total": 3, "PublisherCollection": []},
            {"total": 0},
        ]

        results = list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_PUBLISHER_PROFILES,
                "k",
                ["7"],
                mock.MagicMock(),
            )
        )

        assert results[0].complete is False
        assert (results[0].found, results[0].total) == (1, 3)
        assert len(results[0].records) == 1

    @mock.patch.object(_api, "get")
    def test_a_still_short_campaign_is_incomplete(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A campaign that reports posts it never returns is incomplete."""
        mock_get.return_value = _activity_page([], total=13)
        logger = mock.MagicMock()

        results = list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_ACTIVITY, "k", ["7"], logger
            )
        )

        assert results[0].complete is False
        assert logger.warning.call_args.args[2:4] == (0, 13)

    @mock.patch.object(_api, "get")
    def test_repeated_posts_leave_a_campaign_incomplete(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Two copies of one post do not make up for a missing post."""
        mock_get.return_value = _activity_page([{"Id": 1}, {"Id": 1}], total=2)

        results = list(
            _api.fetch_per_campaign(
                _constants.CAMPAIGN_ACTIVITY, "k", ["7"], mock.MagicMock()
            )
        )

        assert results[0].complete is False

    @mock.patch.object(_api, "get")
    def test_a_failed_campaign_is_skipped(
        self, mock_get: mock.MagicMock
    ) -> None:
        """One bad campaign is kept out of the deletes, not the whole table."""

        def answer(_key: str, path: str, *_args: Any) -> dict[str, Any]:
            if "/7/" in path:
                raise _api.CreatorIQError("API failed")
            return _activity_page([{"Id": 1}], total=1)

        mock_get.side_effect = answer
        logger = mock.MagicMock()

        results = {
            r.campaign_id: r
            for r in _api.fetch_per_campaign(
                _constants.CAMPAIGN_ACTIVITY, "k", ["7", "8"], logger
            )
        }

        assert results["7"].complete is False
        assert not results["7"].records
        assert results["8"].complete is True
        assert "API failed" in str(logger.warning.call_args)

    @mock.patch.object(_api, "get")
    def test_too_many_failed_campaigns_stop_the_fetch(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Many failures point to a bad request, so the table fails."""
        mock_get.side_effect = _api.CreatorIQError("API failed")
        ids = [str(i) for i in range(_constants.MAX_FAILED_CAMPAIGNS + 1)]

        with pytest.raises(_api.CreatorIQError, match="campaigns failed"):
            list(
                _api.fetch_per_campaign(
                    _constants.CAMPAIGN_ACTIVITY, "k", ids, mock.MagicMock()
                )
            )

    @mock.patch.object(_api, "get")
    def test_a_rejected_key_stops_the_fetch(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Every campaign would fail the same way, so stop at once."""
        mock_get.side_effect = _api.CreatorIQAuthError("bad key")

        with pytest.raises(_api.CreatorIQAuthError):
            list(
                _api.fetch_per_campaign(
                    _constants.CAMPAIGN_ACTIVITY, "k", ["7", "8"], _LOGGER
                )
            )

    @mock.patch.object(_api, "get")
    def test_a_code_error_stops_the_fetch(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Only API failures are skipped. A bug fails the step."""
        mock_get.side_effect = KeyError("bug")

        with pytest.raises(KeyError):
            list(
                _api.fetch_per_campaign(
                    _constants.CAMPAIGN_ACTIVITY, "k", ["7"], _LOGGER
                )
            )


def test_campaign_ids_are_distinct_and_sorted() -> None:
    """Blank ids are skipped and the order is numeric."""
    campaigns: list[dict[str, Any]] = [
        {"CampaignId": 10},
        {"CampaignId": 9},
        {"CampaignId": 10},
        {},
    ]

    assert _api.distinct_campaign_ids(campaigns) == ["9", "10"]


def _profile(publisher_id: int) -> dict[str, Any]:
    """One wrapped creator profile."""
    return {"Publisher": {"PublisherId": publisher_id}}


def _activity_page(items: list[dict[str, Any]], total: int) -> dict[str, Any]:
    """One page of a campaign's activity."""
    return {
        "CampaignActivity": {
            "items": items,
            "pagination": {"total_items": total},
        }
    }
