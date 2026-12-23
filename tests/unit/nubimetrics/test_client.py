"""Unit tests for sharkninja.nubimetrics._client.

The transport layer: throttling, retries, budget accounting and the
pagination reader. Exercises the module's helpers directly, as is
conventional in this repo.
"""

import json
import pathlib
from typing import Any, cast
from unittest import mock

import pytest

from sharkninja.nubimetrics import _client, _constants

from . import _helpers


class TestBuildHeaders:
    """The auth headers every call carries."""

    def test_carries_both_credentials(self) -> None:
        """Both documented header names are populated."""
        headers = _client.build_headers("token-value", "key-value")
        assert headers[_constants.X_TOKEN_HEADER] == "token-value"
        assert headers[_constants.SUBSCRIPTION_KEY_HEADER] == "key-value"

    def test_carries_nothing_else(self) -> None:
        """No extra headers, so the request is exactly as documented."""
        assert len(_client.build_headers("a", "b")) == 2


class TestRunBudget:
    """Call and error accounting for one region's run."""

    def test_reserve_counts_calls(self) -> None:
        """Each reservation advances the counter and shrinks the remainder."""
        budget = _client.RunBudget(max_calls=3)
        budget.reserve()
        budget.reserve()
        assert budget.calls_made == 2
        assert budget.remaining == 1

    def test_reserve_raises_at_the_cap(self) -> None:
        """The run stops rather than eating into the shared daily quota."""
        budget = _client.RunBudget(max_calls=2)
        budget.reserve()
        budget.reserve()
        with pytest.raises(_client.BudgetExceededError, match="whole allow"):
            budget.reserve()

    def test_error_rate_ignored_while_sample_is_small(self) -> None:
        """One early failure must not trip a 5% rule on its own."""
        budget = _client.RunBudget(max_calls=100)
        budget.reserve()
        budget.record_attempt(500)
        assert budget.error_responses == 1

    def test_error_rate_raises_once_sample_is_big_enough(self) -> None:
        """Above 5% errors the run stops, per the vendor's terms."""
        budget = _client.RunBudget(max_calls=100)
        for _ in range(_constants.MIN_CALLS_BEFORE_ERROR_RATE_CHECK):
            budget.reserve()
            budget.record_attempt(200)
        # Two errors in ~22 calls is over 5%.
        budget.reserve()
        budget.record_attempt(500)
        with pytest.raises(_client.BudgetExceededError, match="vendor's term"):
            budget.reserve()
            budget.record_attempt(500)

    def test_successful_calls_do_not_count_as_errors(self) -> None:
        """A 2xx leaves the error tally alone."""
        budget = _client.RunBudget(max_calls=1_000)
        budget.reserve()
        budget.record_attempt(200)
        assert budget.error_responses == 0
        assert budget.error_rate == 0.0


class TestRequestWithRetries:
    """Retry and failure behavior around the vendor's status codes."""

    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_returns_on_success(self, mock_get: mock.MagicMock) -> None:
        """Returns the response immediately on a 200."""
        mock_get.return_value = _helpers.mock_response(200, json_body={})
        budget = _client.RunBudget(max_calls=1_000)
        response = _client.request_with_retries(
            _constants.CATEGORIES_ENDPOINT, {}, {}, budget, mock.MagicMock()
        )
        assert response.status_code == 200
        assert mock_get.call_count == 1
        assert budget.calls_made == 1

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_retries_on_429(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """A burst rejection is retried, then succeeds."""
        mock_get.side_effect = [
            _helpers.mock_response(429),
            _helpers.mock_response(200, json_body={}),
        ]
        response = _client.request_with_retries(
            _constants.CATEGORIES_ENDPOINT,
            {},
            {},
            _client.RunBudget(max_calls=1_000),
            mock.MagicMock(),
        )
        assert response.status_code == 200
        assert mock_get.call_count == 2

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_retries_on_5xx_then_gives_up(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """Server errors are retried up to the configured maximum."""
        mock_get.return_value = _helpers.mock_response(503)
        response = _client.request_with_retries(
            _constants.CATEGORIES_ENDPOINT,
            {},
            {},
            _client.RunBudget(max_calls=1_000),
            mock.MagicMock(),
        )
        assert response.status_code == 503
        assert mock_get.call_count == _constants.MAX_RETRIES

    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_403_raises_immediately_naming_the_allowlist(
        self, mock_get: mock.MagicMock
    ) -> None:
        """403 is not retried, and the message points at the IP allowlist.

        The vendor uses 403 both for a non-allowlisted source IP and for the
        daily cap. Neither clears by retrying, and every wasted attempt spends
        the 5% error budget.
        """
        mock_get.return_value = _helpers.mock_response(
            403, json_body={"statusCode": 403, "message": "Forbidden"}
        )
        with pytest.raises(
            _client.NubimetricsForbiddenError, match="IP allowlist"
        ) as excinfo:
            _client.request_with_retries(
                _constants.CATEGORIES_ENDPOINT,
                {},
                {},
                _client.RunBudget(max_calls=1_000),
                mock.MagicMock(),
            )
        assert mock_get.call_count == 1
        assert "Forbidden" in str(excinfo.value)

    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_403_counts_against_the_error_budget(
        self, mock_get: mock.MagicMock
    ) -> None:
        """The rejected call is still recorded before the raise."""
        mock_get.return_value = _helpers.mock_response(403, json_body={})
        budget = _client.RunBudget(max_calls=1_000)
        with pytest.raises(_client.NubimetricsForbiddenError):
            _client.request_with_retries(
                _constants.CATEGORIES_ENDPOINT,
                {},
                {},
                budget,
                mock.MagicMock(),
            )
        assert budget.calls_made == 1
        assert budget.error_responses == 1

    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_404_returns_without_retrying(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A missing resource is not a transient condition."""
        mock_get.return_value = _helpers.mock_response(404, json_body={})
        response = _client.request_with_retries(
            _constants.CATEGORIES_ENDPOINT,
            {},
            {},
            _client.RunBudget(max_calls=1_000),
            mock.MagicMock(),
        )
        assert response.status_code == 404
        assert mock_get.call_count == 1

    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_budget_exhaustion_stops_before_calling(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A spent budget raises without making a request."""
        budget = _client.RunBudget(max_calls=1)
        budget.reserve()
        with pytest.raises(_client.BudgetExceededError):
            _client.request_with_retries(
                _constants.CATEGORIES_ENDPOINT,
                {},
                {},
                budget,
                mock.MagicMock(),
            )
        mock_get.assert_not_called()

    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_sends_the_documented_timeout(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Every call carries a timeout, so a hung vendor cannot stall a run."""
        mock_get.return_value = _helpers.mock_response(200, json_body={})
        _client.request_with_retries(
            _constants.CATEGORIES_ENDPOINT,
            {},
            {},
            _client.RunBudget(max_calls=1_000),
            mock.MagicMock(),
        )
        assert (
            mock_get.call_args.kwargs["timeout"]
            == _constants.REQUEST_TIMEOUT_SECONDS
        )


class TestThrottle:
    """Spacing between calls, against the documented 10/second burst."""

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.time.monotonic")
    def test_sleeps_when_calls_are_too_close(
        self, mock_monotonic: mock.MagicMock, mock_sleep: mock.MagicMock
    ) -> None:
        """A second call straight after the first waits out the interval."""
        mock_monotonic.side_effect = [100.0, 100.0]
        _client.throttle.claim_slot()
        _client.throttle.claim_slot()
        mock_sleep.assert_called_once()
        assert mock_sleep.call_args[0][0] == pytest.approx(
            _constants.MIN_REQUEST_INTERVAL_SECONDS
        )

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.time.monotonic")
    def test_does_not_sleep_when_enough_time_has_passed(
        self, mock_monotonic: mock.MagicMock, mock_sleep: mock.MagicMock
    ) -> None:
        """No wait when the previous slot is already in the past."""
        mock_monotonic.side_effect = [100.0, 200.0]
        _client.throttle.claim_slot()
        _client.throttle.claim_slot()
        mock_sleep.assert_not_called()

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.time.monotonic")
    def test_slots_are_claimed_cumulatively(
        self, mock_monotonic: mock.MagicMock, mock_sleep: mock.MagicMock
    ) -> None:
        """Concurrent callers get staggered starts, not the same one.

        Each claims the next slot and sleeps to it, so three callers arriving
        together wait 0, one interval, and two intervals.
        """
        interval = _constants.MIN_REQUEST_INTERVAL_SECONDS
        mock_monotonic.side_effect = [100.0, 100.0, 100.0]
        for _ in range(3):
            _client.throttle.claim_slot()
        waits = [call[0][0] for call in mock_sleep.call_args_list]
        assert waits == pytest.approx([interval, interval * 2])

    def test_interval_stays_under_the_documented_burst(self) -> None:
        """The configured spacing implies fewer than 10 calls a second."""
        implied_rate = 1 / _constants.MIN_REQUEST_INTERVAL_SECONDS
        assert implied_rate < 10


class TestExtractPage:
    """The pagination reader, across every envelope the doc implies.

    The vendor's notes say to page on hasMoreResults, but the only sample
    response shown is a bare array with nowhere to put one, so both shapes
    have to work.
    """

    def test_bare_array_body_with_header_token(self) -> None:
        """An array body takes its token from the response headers."""
        records, token, _has_more = _client.extract_page(
            _helpers.mock_response(
                200,
                headers={"ContinuationToken": "abc"},
                json_body=[{"id": "1"}, {"id": "2"}],
            )
        )
        assert len(records) == 2
        assert token == "abc"

    def test_bare_array_body_without_token_ends_paging(self) -> None:
        """No token anywhere means this was the last page."""
        records, token, _has_more = _client.extract_page(
            _helpers.mock_response(200, json_body=[{"id": "1"}])
        )
        assert len(records) == 1
        assert token is None

    def test_envelope_body_with_listings_and_token(self) -> None:
        """An object body is read as an envelope."""
        records, token, _has_more = _client.extract_page(
            _helpers.mock_response(
                200,
                json_body={
                    "listings": [{"id": "1"}],
                    "continuationToken": "next",
                    "hasMoreResults": True,
                },
            )
        )
        assert len(records) == 1
        assert token == "next"

    def test_has_more_false_drops_the_token(self) -> None:
        """hasMoreResults wins over a token that is still present."""
        records, token, _has_more = _client.extract_page(
            _helpers.mock_response(
                200,
                json_body={
                    "listings": [{"id": "1"}],
                    "continuationToken": "next",
                    "hasMoreResults": False,
                },
            )
        )
        assert len(records) == 1
        assert token is None

    def test_has_more_false_in_headers_drops_the_token(self) -> None:
        """The header spelling of hasMoreResults is honored too."""
        _records, token, _has_more = _client.extract_page(
            _helpers.mock_response(
                200,
                headers={
                    "ContinuationToken": "next",
                    "hasMoreResults": "false",
                },
                json_body=[{"id": "1"}],
            )
        )
        assert token is None

    @pytest.mark.parametrize(
        "records_key",
        [
            "listings",
            "Listings",
            "items",
            "Items",
            "results",
            "Results",
            "data",
            "Data",
            "records",
            "Records",
        ],
    )
    def test_recognizes_each_plausible_records_key(
        self, records_key: str
    ) -> None:
        """Any of the likely envelope key names yields the records."""
        records, _token, _has_more = _client.extract_page(
            _helpers.mock_response(200, json_body={records_key: [{"id": "1"}]})
        )
        assert len(records) == 1

    def test_body_token_beats_header_token(self) -> None:
        """An envelope's own token is preferred over the header."""
        _records, token, _has_more = _client.extract_page(
            _helpers.mock_response(
                200,
                headers={"ContinuationToken": "from-header"},
                json_body={
                    "listings": [{"id": "1"}],
                    "continuationToken": "from-body",
                },
            )
        )
        assert token == "from-body"

    def test_blank_token_ends_paging(self) -> None:
        """A whitespace-only token is treated as absent."""
        _records, token, _has_more = _client.extract_page(
            _helpers.mock_response(
                200,
                json_body={
                    "listings": [{"id": "1"}],
                    "continuationToken": "  ",
                },
            )
        )
        assert token is None

    def test_non_dict_items_are_dropped(self) -> None:
        """A stray scalar in the array cannot reach the loader."""
        records, _token, _has_more = _client.extract_page(
            _helpers.mock_response(200, json_body=[{"id": "1"}, "junk", None])
        )
        assert records == [{"id": "1"}]

    def test_unparseable_body_raises(self) -> None:
        """A non-JSON body must not read as an empty page.

        It used to return Page([], None, None), which on the first page is
        indistinguishable from a genuinely empty category - so a gateway
        serving HTML under a 200 became a successful empty load and nothing
        downstream could tell.
        """
        with pytest.raises(_client.NubimetricsProtocolError, match="not JSON"):
            _client.extract_page(
                _helpers.mock_response(200, raise_on_json=True)
            )

    def test_unexpected_body_type_raises(self) -> None:
        """A scalar body is a shape nobody has seen; fail loudly, not empty."""
        with pytest.raises(
            _client.NubimetricsProtocolError, match="not an array"
        ):
            _client.extract_page(_helpers.mock_response(200, json_body=42))

    def test_the_protocol_error_does_not_leak_the_seller_id(self) -> None:
        """The message names the URL, which carries SellerId in its query."""
        response = _helpers.mock_response(200, raise_on_json=True)
        response.url = (
            f"{_constants.SALES_LISTINGS_ENDPOINT}"
            "?SellerId=9007135164010098&SiteId=MLA"
        )
        with pytest.raises(_client.NubimetricsProtocolError) as caught:
            _client.extract_page(response)
        assert "9007135164010098" not in str(caught.value)

    def test_envelope_without_records_key_raises(self) -> None:
        """An object carrying none of the recognized keys is a protocol fault.

        Treating it as an empty page ended pagination normally and reported a
        successful empty load - a gateway error envelope under a 200, or the
        vendor renaming `results`, would both have looked like a category with
        no listings.
        """
        with pytest.raises(
            _client.NubimetricsProtocolError, match="expected record keys"
        ):
            _client.extract_page(
                _helpers.mock_response(
                    200, json_body={"unexpected": [{"id": "1"}]}
                )
            )

    def test_reads_the_vendor_message(self) -> None:
        """The documented error body is summarized by its message."""
        assert (
            _client.describe_error(
                _helpers.mock_response(
                    403, json_body={"statusCode": 403, "message": "Forbidden"}
                )
            )
            == "Forbidden"
        )

    def test_falls_back_to_text_for_non_json(self) -> None:
        """A gateway can answer with plain text before the service is hit."""
        response = _helpers.mock_response(502, raise_on_json=True)
        response.text = "Bad Gateway"
        assert _client.describe_error(response) == "Bad Gateway"


class TestRetryWaitSeconds:
    """Backoff, which is exponential because the vendor sends no hints."""

    def test_grows_exponentially(self) -> None:
        """Each attempt waits longer than the last."""
        waits = [_client.retry_wait_seconds(attempt) for attempt in range(4)]
        assert waits == [1, 2, 4, 8]

    def test_is_capped(self) -> None:
        """A long run of failures cannot sleep for hours."""
        assert (
            _client.retry_wait_seconds(30) == _constants.MAX_RETRY_WAIT_SECONDS
        )


class TestHeaderCaseInsensitivity:
    """Header lookups must survive whatever casing the vendor sends.

    An earlier version copied response.headers into a plain dict, which threw
    away requests' case-insensitive mapping. Any casing but the two literals in
    the lookup tuple would then be missed, the token lost, and each category
    silently truncated to its first page.
    """

    @pytest.mark.parametrize(
        "header_name",
        [
            "ContinuationToken",
            "continuationtoken",
            "CONTINUATIONTOKEN",
            "X-Continuation-Token",
            "x-continuation-token",
        ],
    )
    def test_token_is_found_under_any_casing(self, header_name: str) -> None:
        """Every casing of the two known header spellings resolves."""
        _records, token, _has_more = _client.extract_page(
            _helpers.mock_response(
                200, headers={header_name: "abc"}, json_body=[{"id": "1"}]
            )
        )
        assert token == "abc"

    @pytest.mark.parametrize(
        "header_name", ["hasMoreResults", "HASMORERESULTS", "hasmoreresults"]
    )
    def test_has_more_is_found_under_any_casing(
        self, header_name: str
    ) -> None:
        """A false flag ends paging whatever casing it arrives in."""
        _records, token, _has_more = _client.extract_page(
            _helpers.mock_response(
                200,
                headers={"ContinuationToken": "abc", header_name: "false"},
                json_body=[{"id": "1"}],
            )
        )
        assert token is None


class TestErrorBudgetCountsAttempts:
    """The 5% guard measures what the vendor measures.

    An earlier version booked one error per settled request, so five retried
    503s counted once. That understated the rate we actually present the vendor
    by up to MAX_RETRIES - the wrong direction to be wrong in, since the
    penalty is a block and a block arrives as a 403, indistinguishable from the
    IP allowlist rejection.
    """

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_every_attempt_counts_toward_the_error_tally(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """Four 503s then a 200 is four error responses, as the vendor sees."""
        mock_get.side_effect = [
            _helpers.mock_response(503),
            _helpers.mock_response(503),
            _helpers.mock_response(503),
            _helpers.mock_response(503),
            _helpers.mock_response(200, json_body={}),
        ]
        budget = _client.RunBudget(max_calls=1_000)
        _client.request_with_retries(
            _constants.CATEGORIES_ENDPOINT, {}, {}, budget, mock.MagicMock()
        )
        assert budget.error_responses == 4
        assert budget.calls_made == 5
        # One logical request, however many attempts it took.
        assert budget.requests_made == 1

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_settled_requests_are_tracked_separately(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """Both figures are available, so metadata can show attempts vs requests."""
        mock_get.return_value = _helpers.mock_response(200, json_body={})
        budget = _client.RunBudget(max_calls=1_000)
        for _ in range(3):
            _client.request_with_retries(
                _constants.CATEGORIES_ENDPOINT,
                {},
                {},
                budget,
                mock.MagicMock(),
            )
        assert budget.calls_made == 3
        assert budget.requests_made == 3
        assert budget.error_responses == 0

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_a_retry_storm_aborts_the_run(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """Intended: continuing would only deepen a breach in progress."""
        budget = _client.RunBudget(max_calls=1_000)
        mock_get.return_value = _helpers.mock_response(200, json_body={})
        for _ in range(_constants.MIN_CALLS_BEFORE_ERROR_RATE_CHECK):
            _client.request_with_retries(
                _constants.CATEGORIES_ENDPOINT,
                {},
                {},
                budget,
                mock.MagicMock(),
            )
        mock_get.return_value = _helpers.mock_response(503)
        with pytest.raises(_client.BudgetExceededError, match="vendor counts"):
            for _ in range(5):
                _client.request_with_retries(
                    _constants.CATEGORIES_ENDPOINT,
                    {},
                    {},
                    budget,
                    mock.MagicMock(),
                )

    def test_error_rate_is_attempts_based(self) -> None:
        """The denominator is attempts, matching the vendor's accounting."""
        budget = _client.RunBudget(max_calls=1_000)
        for _ in range(10):
            budget.reserve()
        budget.error_responses = 1
        assert budget.error_rate == pytest.approx(0.1)


class TestErrorRateSampleFloor:
    """The rate guard needs a sample, and a tiny budget never gets one."""

    def test_a_small_budget_never_judges_the_rate(self) -> None:
        """The categories budget cannot reach the sample floor, by design.

        Its ceiling is below MIN_CALLS_BEFORE_ERROR_RATE_CHECK, so the guard
        stays inert: the endpoint is a single call, where one failure would
        read as 100% and a rate means nothing. The call ceiling still applies.
        """
        assert (
            _constants.MAX_CALLS_PER_CATEGORIES_RUN
            < _constants.MIN_CALLS_BEFORE_ERROR_RATE_CHECK
        )
        budget = _client.RunBudget(
            max_calls=_constants.MAX_CALLS_PER_CATEGORIES_RUN
        )
        for _ in range(_constants.MAX_CALLS_PER_CATEGORIES_RUN):
            budget.reserve()
            budget.record_attempt(500)
        assert budget.error_rate == 1.0

    def test_a_large_budget_does_judge_the_rate(self) -> None:
        """The listings budget is well above the floor, so the guard applies."""
        budget = _client.RunBudget(
            max_calls=_constants.MAX_CALLS_PER_LISTINGS_RUN
        )
        with pytest.raises(_client.BudgetExceededError):
            for _ in range(_constants.MIN_CALLS_BEFORE_ERROR_RATE_CHECK + 1):
                budget.reserve()
                budget.record_attempt(500)


class TestRunBudgetRequiresAnExplicitCeiling:
    """No default ceiling, so two budgets cannot silently double a market's.

    Each asset previously constructed RunBudget() with a defaulted cap, so a
    market's real allowance was twice the documented per-run share.
    """

    def test_max_calls_is_required(self) -> None:
        """Constructing without a ceiling is a TypeError, not a guess."""
        with pytest.raises(TypeError):
            # pylint: disable-next=no-value-for-parameter
            _client.RunBudget()  # type: ignore[call-arg]

    def test_ceiling_is_readable(self) -> None:
        """Messages and metadata can report what the budget was."""
        assert _client.RunBudget(max_calls=42).max_calls == 42


class TestRecordsKeyCasing:
    """The records key is the one whose failure is silent.

    A missed records key yields no rows rather than a null column, and an empty
    market-month is only a warning on the open month - the month the daily
    schedule always targets. A camelCase-only list would therefore report
    success every day for up to a month before the lookback-window partition
    raised. This was the one key list left without PascalCase.
    """

    def test_pascal_case_envelope_is_read(self) -> None:
        """The casing a .NET serializer behind APIM actually emits."""
        page = _client.extract_page(
            _helpers.mock_response(
                200, json_body={"Listings": [{"id": "1"}, {"id": "2"}]}
            )
        )
        assert len(page.records) == 2

    def test_every_records_key_has_a_pascal_case_variant(self) -> None:
        """No key may be camelCase-only, given the response is unconfirmed."""
        keys = _client.RECORD_LIST_KEYS
        for key in keys:
            variant = key[0].upper() + key[1:]
            assert variant in keys, f"{key} has no PascalCase variant"


class TestAgainstTheLiveEnvelope:
    """Locks in the response shape observed on the first successful call.

    Captured 2026-08-31 from MLA/MLA125429 once the vendor allowlisted our
    egress IP. Values that identify a third-party seller or listing are
    replaced with placeholders; every key name and value type is as sent.

    Until this ran, the envelope was the module's biggest unknown - the vendor
    doc names a hasMoreResults flag but its only sample response is a bare
    array with nowhere to put one.
    """

    @staticmethod
    def _live_page() -> dict[str, Any]:
        path = (
            pathlib.Path(__file__).parent
            / "fixtures"
            / "sales_listings_page.json"
        )
        return cast(
            dict[str, Any], json.loads(path.read_text(encoding="utf-8"))
        )

    def test_envelope_is_parsed(self) -> None:
        """results / hasMoreResults / continuationToken, all in the body."""
        page = _client.extract_page(
            _helpers.mock_response(200, json_body=self._live_page())
        )
        assert len(page.records) == 1
        assert page.token == "2"
        assert page.has_more is True

    def test_the_records_key_is_results(self) -> None:
        """Not `listings`, which the doc's wording would have suggested."""
        assert "results" in self._live_page()

    def test_the_token_is_in_the_body_not_the_headers(self) -> None:
        """Settles the open question: no header carried it."""
        page = _client.extract_page(
            _helpers.mock_response(200, json_body=self._live_page())
        )
        assert page.token is not None

    def test_mercadopago_uses_the_lowercase_spelling(self) -> None:
        """The vendor's sample was right and its own DTO was wrong.

        Live sends acceptsMercadopago; the DTO declares AcceptsMercadoPago.
        The COPY reads both, so a correction on their side cannot null it.
        """
        record = self._live_page()["results"][0]
        assert "acceptsMercadopago" in record
        assert "acceptsMercadoPago" not in record

    def test_undocumented_fields_are_present(self) -> None:
        """offersFlex and offersFull appear live but not in the 2022 DTO.

        This is what the raw json_data column was kept for. Both are now
        typed columns as well.
        """
        record = self._live_page()["results"][0]
        assert record["offersFlex"] in ("Si", "No")
        assert record["offersFull"] in ("Si", "No")

    def test_page_size_matches_the_observed_value(self) -> None:
        """The vendor documents 200; the live API returned 300."""
        assert _constants.PAGE_SIZE == 300


class TestUrlRedaction:
    """Error logs must not carry the seller id.

    resolve_credentials treats the seller id as a credential - its own env var,
    its own must-be-set error - and SiteCredentials.__repr__ redacts it because
    Dagster run logs are retained and widely readable. requests puts the whole
    prepared query string on response.url, seller id included, so logging that
    would undo all of it on every 4xx and 5xx.
    """

    _URL = (
        "https://am-apiservice-prod.azure-api.net/corporateapi/api/v1/"
        "ItemsReport/Sales-Listings"
        "?SellerId=1234567890123456&SiteId=MLA&Date=2026-08-01"
    )

    def test_the_query_string_is_dropped(self) -> None:
        """Only the path survives."""
        assert _client.redact_url(self._URL) == (
            "https://am-apiservice-prod.azure-api.net/corporateapi/api/v1/"
            "ItemsReport/Sales-Listings"
        )

    def test_the_seller_id_is_gone(self) -> None:
        """The specific value that must never reach a log."""
        assert "1234567890123456" not in _client.redact_url(self._URL)

    def test_a_url_without_a_query_is_unchanged(self) -> None:
        """No query, nothing to strip."""
        assert _client.redact_url("https://x/y") == "https://x/y"

    def test_none_is_handled(self) -> None:
        """response.url is Optional on the type stubs."""
        assert _client.redact_url(None) == "<unknown url>"

    def test_raise_for_status_logs_no_credential(self) -> None:
        """End to end: the error log line for a real failing request."""
        response = _helpers.mock_response(
            403, json_body={"statusCode": 403, "message": "Forbidden"}
        )
        response.url = self._URL

        logger = mock.MagicMock()
        with pytest.raises(_client.NubimetricsStatusError):
            _client.raise_for_status(response, logger)
        logged = " ".join(str(c) for c in logger.error.call_args_list)
        assert "1234567890123456" not in logged
        assert "SellerId" not in logged
        # Still says which endpoint failed, which is the point of the log.
        assert "Sales-Listings" in logged
