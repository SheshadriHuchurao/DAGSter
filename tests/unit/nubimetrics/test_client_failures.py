"""Unit tests for sharkninja.nubimetrics._client failure handling.

Which failures are retried, which are permanent, and what each costs against
the vendor's daily call cap and its 5% error budget. The rest of the transport
layer is in test_client.py.
"""

from unittest import mock

import pytest
import requests

from sharkninja.nubimetrics import _client, _constants

from . import _helpers


class TestOutOfRangeMonth:
    """A month the vendor does not serve fails fast, not five times.

    Measured 2026-09-01 against the live API: any month other than the current
    or previous one answers 500 with "The period requested is not included in
    this API service. You can only request a current month or the previous
    month." 500 is in RETRYABLE_STATUS_CODES, so before this the client retried
    a permanently-failing request MAX_RETRIES times - five calls of quota and,
    far worse, five entries against the vendor's 5% error budget. Probing three
    out-of-range months drove the measured rate to 90% and tripped
    BudgetExceededError.
    """

    _BODY = {
        "Code": 500,
        "Message": (
            "The period requested is not included in this API service. You "
            "can only request a current month or the previous month."
        ),
    }

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_it_raises_without_retrying(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """One call, not MAX_RETRIES."""
        mock_get.return_value = _helpers.mock_response(
            500, json_body=self._BODY
        )
        budget = _client.RunBudget(max_calls=1_000)
        with pytest.raises(_client.NubimetricsMonthUnavailableError):
            _client.request_with_retries(
                _constants.SALES_LISTINGS_ENDPOINT,
                {},
                {},
                budget,
                mock.MagicMock(),
            )
        assert mock_get.call_count == 1

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_the_message_explains_the_two_month_window(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """The error has to say why no retry will help."""
        mock_get.return_value = _helpers.mock_response(
            500, json_body=self._BODY
        )
        with pytest.raises(
            _client.NubimetricsMonthUnavailableError,
            match="current and previous calendar month",
        ):
            _client.request_with_retries(
                _constants.SALES_LISTINGS_ENDPOINT,
                {},
                {},
                _client.RunBudget(max_calls=1_000),
                mock.MagicMock(),
            )

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_an_ordinary_500_is_still_retried(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """The narrowing must not cost the genuine transient case.

        A 500 without the marker is a real server fault and retrying is the
        whole point of the loop.
        """
        mock_get.side_effect = [
            _helpers.mock_response(
                500, json_body={"Code": 500, "Message": "oops"}
            ),
            _helpers.mock_response(200, json_body={}),
        ]
        response = _client.request_with_retries(
            _constants.SALES_LISTINGS_ENDPOINT,
            {},
            {},
            _client.RunBudget(max_calls=1_000),
            mock.MagicMock(),
        )
        assert response.status_code == 200
        assert mock_get.call_count == 2

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_it_costs_one_error_not_five(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """The point of the fix: the 5% error budget is not drained."""
        mock_get.return_value = _helpers.mock_response(
            500, json_body=self._BODY
        )
        budget = _client.RunBudget(max_calls=1_000)
        with pytest.raises(_client.NubimetricsMonthUnavailableError):
            _client.request_with_retries(
                _constants.SALES_LISTINGS_ENDPOINT,
                {},
                {},
                budget,
                mock.MagicMock(),
            )
        assert budget.calls_made == 1
        assert budget.error_responses == 1


class TestTransportFailuresAreRetried:
    """A timeout must be retried, not kill the step.

    Found live: with five markets fanning out concurrently the vendor read-
    timed out on three of them mid-run and those steps died, even though the
    condition was transient and the identical run had succeeded minutes
    earlier. RETRYABLE_STATUS_CODES could not help - a timeout raises before
    any status exists, so it bypassed the retry loop entirely.
    """

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_read_timeout_is_retried_then_succeeds(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """The exact exception seen in the failing run."""
        mock_get.side_effect = [
            requests.exceptions.ReadTimeout("read timed out"),
            requests.exceptions.ReadTimeout("read timed out"),
            _helpers.mock_response(200, json_body={}),
        ]
        budget = _client.RunBudget(max_calls=1_000)
        response = _client.request_with_retries(
            _constants.CATEGORIES_ENDPOINT, {}, {}, budget, mock.MagicMock()
        )
        assert response.status_code == 200
        assert mock_get.call_count == 3

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_connection_error_is_retried(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """Covers the SSL handshake timeout seen alongside the read timeouts."""
        mock_get.side_effect = [
            requests.exceptions.ConnectionError("handshake timed out"),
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

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_chunked_encoding_error_is_retried(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """The connection dropping mid-body must not kill the market.

        Seen live 2026-09-01: ChunkedEncodingError wrapping
        BrokenPipeError(32) after the headers had arrived took out the whole
        MLA market. It escaped the retry loop because ChunkedEncodingError
        descends from RequestException, NOT ConnectionError, so listing the
        latter did not cover it.
        """
        mock_get.side_effect = [
            requests.exceptions.ChunkedEncodingError(
                "Connection broken: BrokenPipeError(32, 'Broken pipe')"
            ),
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
    def test_content_decoding_error_is_retried(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """Same family: a body that arrived but could not be decoded."""
        mock_get.side_effect = [
            requests.exceptions.ContentDecodingError("bad gzip"),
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

    def test_body_read_faults_are_not_connection_error_subclasses(
        self,
    ) -> None:
        """Pins WHY both are listed explicitly, so nobody prunes them.

        If either became a ConnectionError subclass this test would fail and
        the redundant entry could be dropped. Until then, removing them
        reintroduces the live MLA failure.
        """
        assert not issubclass(
            requests.exceptions.ChunkedEncodingError,
            requests.exceptions.ConnectionError,
        )
        assert not issubclass(
            requests.exceptions.ContentDecodingError,
            requests.exceptions.ConnectionError,
        )
        for fault in (
            requests.exceptions.ChunkedEncodingError,
            requests.exceptions.ContentDecodingError,
        ):
            assert fault in _client.RETRYABLE_EXCEPTIONS

    def test_an_http_error_is_not_retried_as_a_transport_fault(self) -> None:
        """The set must stay narrow: HTTPError is handled by status, not here."""
        assert (
            requests.exceptions.HTTPError not in _client.RETRYABLE_EXCEPTIONS
        )

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_persistent_timeout_eventually_raises(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """Retries are bounded; a genuinely dead endpoint still fails."""
        mock_get.side_effect = requests.exceptions.ReadTimeout("dead")
        with pytest.raises(_client.NubimetricsRequestError):
            _client.request_with_retries(
                _constants.CATEGORIES_ENDPOINT,
                {},
                {},
                _client.RunBudget(max_calls=1_000),
                mock.MagicMock(),
            )
        assert mock_get.call_count == _constants.MAX_RETRIES

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_timeouts_spend_quota_but_not_the_error_budget(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """A timeout produced no response, so it is not an error RESPONSE.

        The vendor's 5% allowance counts error responses; a request that never
        got one cannot be among them. It still consumed a call against the
        30,000/day cap, which is what calls_made tracks. Counting it both ways
        would let a flaky link fail a market whose requests all succeeded.
        """
        mock_get.side_effect = [
            requests.exceptions.ReadTimeout("t"),
            _helpers.mock_response(200, json_body={}),
        ]
        budget = _client.RunBudget(max_calls=1_000)
        _client.request_with_retries(
            _constants.CATEGORIES_ENDPOINT, {}, {}, budget, mock.MagicMock()
        )
        assert budget.calls_made == 2
        assert budget.error_responses == 0

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_http_errors_still_count(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """The exclusion is narrow: a real 5xx response is still an error."""
        mock_get.return_value = _helpers.mock_response(503)
        budget = _client.RunBudget(max_calls=1_000)
        _client.request_with_retries(
            _constants.CATEGORIES_ENDPOINT, {}, {}, budget, mock.MagicMock()
        )
        assert budget.error_responses == _constants.MAX_RETRIES

    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_a_non_transient_request_error_is_not_retried(
        self, mock_get: mock.MagicMock
    ) -> None:
        """InvalidURL would fail identically every time; retrying wastes quota.

        It is also re-raised as NubimetricsRequestError rather than escaping
        raw: requests puts the prepared URL inside the message, so the original
        would have carried SellerId into Dagster's retained exception logs.
        """
        mock_get.side_effect = requests.exceptions.InvalidURL("bad url")
        with pytest.raises(_client.NubimetricsRequestError):
            _client.request_with_retries(
                _constants.CATEGORIES_ENDPOINT,
                {},
                {},
                _client.RunBudget(max_calls=1_000),
                mock.MagicMock(),
            )
        assert mock_get.call_count == 1

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_a_non_transient_request_error_hides_the_seller_id(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """The leak this closed, with the URL requests would have embedded."""
        leaky = requests.exceptions.InvalidURL(
            f"Failed to parse: {_constants.SALES_LISTINGS_ENDPOINT}"
            "?SellerId=9007135164010098&SiteId=MLA"
        )
        mock_get.side_effect = leaky
        with pytest.raises(_client.NubimetricsRequestError) as caught:
            _client.request_with_retries(
                _constants.SALES_LISTINGS_ENDPOINT,
                {},
                {},
                _client.RunBudget(max_calls=1_000),
                mock.MagicMock(),
            )
        rendered = str(caught.value)
        assert "9007135164010098" not in rendered
        # Not chained either: __cause__ would print the raw URL in a traceback.
        assert caught.value.__cause__ is None

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_a_non_transient_request_error_counts_one_call(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """The vendor saw an attempt, so the budget records one."""
        mock_get.side_effect = requests.exceptions.InvalidURL("bad url")
        budget = _client.RunBudget(max_calls=1_000)
        with pytest.raises(_client.NubimetricsRequestError):
            _client.request_with_retries(
                _constants.CATEGORIES_ENDPOINT,
                {},
                {},
                budget,
                mock.MagicMock(),
            )
        assert budget.calls_made == 1
        assert budget.error_responses == 0

    @mock.patch("sharkninja.nubimetrics._client.time.sleep")
    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_the_timeout_message_carries_no_credential(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """The logs AND the raised exception both go through redact_url.

        The exception matters as much as the logs: a bare re-raise handed back
        requests' own error, whose message embeds the prepared URL, so the
        credential reached Dagster's retained traceback even with every log
        line redacted.
        """
        mock_get.side_effect = requests.exceptions.ReadTimeout("t")
        logger = mock.MagicMock()
        url = f"{_constants.CATEGORIES_ENDPOINT}?SellerId=1234567890123456"
        with pytest.raises(_client.NubimetricsRequestError) as caught:
            _client.request_with_retries(
                url, {}, {}, _client.RunBudget(max_calls=1_000), logger
            )
        logged = " ".join(
            str(c)
            for c in logger.warning.call_args_list
            + logger.error.call_args_list
        )
        assert "1234567890123456" not in logged
        assert "1234567890123456" not in str(caught.value)
        assert caught.value.__cause__ is None
