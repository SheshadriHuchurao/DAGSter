"""Unit tests for sharkninja.meltwater._client.

The transport layer: retries, rate-limit accounting and error parsing.
Exercises the module's helpers directly, as is conventional in this repo.
"""

# pylint: disable=protected-access

from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import requests
from requests.structures import CaseInsensitiveDict

from sharkninja.meltwater import _client, _constants


def _response(
    status_code: int = 200,
    headers: dict[str, str] | None = None,
    json_body: Any = None,
) -> MagicMock:
    """A mock requests.Response with the given status, headers, and body."""
    response = MagicMock(spec=requests.Response)
    response.status_code = status_code
    response.headers = headers or {}
    response.url = "https://api.meltwater.com/v3/analytics/1"
    response.json.return_value = json_body
    return response


class TestRequestWithRetries:
    """Retry behavior around 429 / 5xx responses."""

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_returns_on_success(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Returns the response immediately on a 200."""
        mock_get.return_value = _response(200)
        response = _client.request_with_retries(
            "https://example.com", "token", {}, MagicMock()
        )
        assert response.status_code == 200
        assert mock_get.call_count == 1

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_sends_api_key_in_the_apikey_header(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """The token travels in the `apikey` header, not a query parameter."""
        mock_get.return_value = _response(200)
        _client.request_with_retries(
            "https://example.com", "secret-token", {"a": "b"}, MagicMock()
        )
        _, kwargs = mock_get.call_args
        assert kwargs["headers"] == {"apikey": "secret-token"}
        assert "apikey" not in kwargs["params"]

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_always_passes_a_timeout(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """A timeout is always supplied so a hung API cannot stall a run."""
        mock_get.return_value = _response(200)
        _client.request_with_retries(
            "https://example.com", "token", {}, MagicMock()
        )
        _, kwargs = mock_get.call_args
        assert kwargs["timeout"] == _constants.REQUEST_TIMEOUT_SECONDS

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_retries_on_429_then_succeeds(
        self, mock_get: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """A 429 is retried and the next response returned."""
        mock_get.side_effect = [
            _response(429, {"RateLimit-Day-Remaining": "400"}),
            _response(200),
        ]
        response = _client.request_with_retries(
            "https://example.com", "token", {}, MagicMock()
        )
        assert response.status_code == 200
        assert mock_get.call_count == 2
        mock_sleep.assert_called_once()

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_retries_on_503(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """A 503 from the analytics tier is retried."""
        mock_get.side_effect = [_response(503), _response(200)]
        response = _client.request_with_retries(
            "https://example.com", "token", {}, MagicMock()
        )
        assert response.status_code == 200
        assert mock_get.call_count == 2

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_does_not_retry_a_404(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """A non-retryable status is returned without another attempt."""
        mock_get.return_value = _response(404)
        response = _client.request_with_retries(
            "https://example.com", "token", {}, MagicMock()
        )
        assert response.status_code == 404
        assert mock_get.call_count == 1

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_exhausted_daily_quota_fails_fast(
        self, mock_get: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """A 429 with zero daily quota left aborts instead of retrying.

        Retrying cannot succeed before tomorrow, and a part-loaded partition
        would bias every Share of Voice ratio built from it.
        """
        mock_get.return_value = _response(
            429, {"RateLimit-Day-Remaining": "0"}
        )
        with pytest.raises(RuntimeError, match="daily API quota is exhausted"):
            _client.request_with_retries(
                "https://example.com", "token", {}, MagicMock()
            )
        assert mock_get.call_count == 1
        mock_sleep.assert_not_called()

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_gives_up_after_max_retries(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """The last response is returned once retries are exhausted."""
        mock_get.return_value = _response(503)
        response = _client.request_with_retries(
            "https://example.com", "token", {}, MagicMock()
        )
        assert response.status_code == 503
        assert mock_get.call_count == _constants.MAX_RETRIES

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_final_attempt_does_not_claim_a_retry_is_coming(
        self, mock_get: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """The last failure logs giving up, not retrying.

        Logging "Retrying in Ns" and then returning misleads whoever is
        reading the run during an incident.
        """
        mock_get.return_value = _response(503)
        logger = MagicMock()
        _client.request_with_retries(
            "https://example.com", "token", {}, logger
        )

        assert logger.warning.call_count == _constants.MAX_RETRIES - 1
        logger.error.assert_called_once()
        assert "Giving up" in str(logger.error.call_args)
        # One sleep fewer than attempts: none after the final failure.
        assert mock_sleep.call_count == _constants.MAX_RETRIES - 1


class TestRetryWaitSeconds:
    """Wait time comes from the *-Reset headers, which hold SECONDS REMAINING.

    Confirmed against a live analytics response on 2026-07-30:
    ``Ratelimit-Minute-Reset: 60``, ``Ratelimit-Day-Reset: 86400``. Treating
    these as Unix timestamps (as the wording elsewhere suggests) silently
    disables the header, because ``value - now`` goes hugely negative.
    """

    def test_prefers_the_shortest_window(self) -> None:
        """With both present the minute window wins over the daily one."""
        wait = _client.retry_wait_seconds(
            _response(
                429,
                {
                    "RateLimit-Minute-Reset": "45",
                    "RateLimit-Day-Reset": "86400",
                },
            ),
            0,
        )
        assert wait == 45

    def test_clamps_the_daily_reset(self) -> None:
        """The live daily value of 86400 must not stall a run for a day."""
        wait = _client.retry_wait_seconds(
            _response(429, {"RateLimit-Day-Reset": "86400"}), 0
        )
        assert wait == _constants.MAX_RETRY_WAIT_SECONDS

    def test_does_not_treat_reset_as_a_unix_timestamp(self) -> None:
        """Regression guard for the epoch misreading.

        Under the old epoch arithmetic a value of 60 produced a large negative
        number, the header was discarded, and the wait silently collapsed to
        exponential backoff.
        """
        wait = _client.retry_wait_seconds(
            _response(429, {"RateLimit-Minute-Reset": "60"}), 5
        )
        assert wait == 60
        assert wait != min(2**5, _constants.MAX_RETRY_WAIT_SECONDS)

    def test_falls_back_to_exponential_backoff(self) -> None:
        """With no usable reset header, backoff doubles per attempt."""
        assert _client.retry_wait_seconds(_response(503), 0) == 1
        assert _client.retry_wait_seconds(_response(503), 3) == 8

    @pytest.mark.parametrize(
        ("reset", "attempt", "expected"),
        [("soon", 2, 4), ("0", 1, 2)],
        ids=["malformed", "zero"],
    )
    def test_unusable_reset_falls_back_to_backoff(
        self, reset: str, attempt: int, expected: int
    ) -> None:
        """A reset we cannot use falls through to exponential backoff.

        Malformed must not crash; zero must not busy-loop.
        """
        response = _response(429, {"RateLimit-Minute-Reset": reset})
        assert _client.retry_wait_seconds(response, attempt) == expected

    def test_backoff_is_clamped_too(self) -> None:
        """Exponential backoff cannot exceed the cap on a late attempt."""
        assert (
            _client.retry_wait_seconds(_response(503), 20)
            == _constants.MAX_RETRY_WAIT_SECONDS
        )


class TestRateLimitHeaderCapture:
    """The header set matches what the API actually sends."""

    def _live_headers(self) -> dict[str, str]:
        """The exact headers observed on a live analytics call, 2026-07-30."""
        return {
            "Ratelimit-Day-Cost": "1",
            "Ratelimit-Day-Limit": "500",
            "Ratelimit-Day-Remaining": "499",
            "Ratelimit-Day-Reset": "86400",
            "Ratelimit-Minute-Limit": "100",
            "Ratelimit-Minute-Remaining": "99",
            "Ratelimit-Minute-Reset": "60",
            "X-RateLimit-Limit-Hour": "2000",
            "X-RateLimit-Remaining-Hour": "1999",
            "Content-Type": "application/json",
        }

    def test_captures_every_live_rate_limit_header(self) -> None:
        """All nine observed rate-limit headers are picked up."""
        response = MagicMock(spec=requests.Response)
        response.headers = requests.structures.CaseInsensitiveDict(
            self._live_headers()
        )
        captured = _client.rate_limit_headers(response)
        assert len(captured) == 9
        assert "Content-Type" not in captured

    def test_daily_remaining_is_readable_from_live_casing(self) -> None:
        """The wire casing differs from ours; lookup must still resolve.

        The API sends ``Ratelimit-Day-Remaining`` while the constant reads
        ``RateLimit-Day-Remaining``.
        """
        response = MagicMock(spec=requests.Response)
        response.headers = requests.structures.CaseInsensitiveDict(
            self._live_headers()
        )
        captured = _client.rate_limit_headers(response)
        assert captured[_client.DAY_REMAINING_HEADER] == "499"

    def test_absent_headers_yield_an_empty_mapping(self) -> None:
        """A response with no rate-limit headers is not an error."""
        assert _client.rate_limit_headers(_response(200)) == {}


class TestCheckRemainingQuota:
    """Meltwater's own counter is the authority on what is left today.

    The pre-flight guard only knows about this run; the daily quota is shared
    across everything at SharkNinja that talks to the API.
    """

    def test_aborts_when_quota_cannot_finish_the_partition(self) -> None:
        """Stops before a partial load rather than grinding into a 429."""
        with pytest.raises(RuntimeError, match="Aborting before a partial"):
            _client.check_remaining_quota(
                {"RateLimit-Day-Remaining": "3"}, 10, MagicMock()
            )

    def test_warns_when_quota_is_merely_tight(self) -> None:
        """A near-miss is surfaced without failing the run."""
        logger = MagicMock()
        _client.check_remaining_quota(
            {"RateLimit-Day-Remaining": "15"}, 10, logger
        )
        logger.warning.assert_called_once()

    @pytest.mark.parametrize(
        "headers",
        [{}, {"RateLimit-Day-Remaining": "lots"}],
        ids=["absent", "malformed"],
    )
    def test_unusable_header_warns_rather_than_passing_silently(
        self, headers: dict
    ) -> None:
        """A header we cannot read disables the check, so it must be loud.

        /v3/searches genuinely omits the daily tier, so this cannot raise.
        But if Meltwater renamed or dropped the header on analytics responses
        the guard would go dark, and a silent pass looks identical to a pass.
        """
        logger = MagicMock()
        _client.check_remaining_quota(headers, 10, logger)
        logger.warning.assert_called_once()

    def test_logs_quota_left_against_calls_needed(self) -> None:
        """Each call reports the calls left and the calls still needed."""
        logger = MagicMock()
        _client.check_remaining_quota(
            {"RateLimit-Day-Remaining": "499"}, 100, logger
        )
        assert "499 API calls left today, 100 still needed" in (
            logger.info.call_args.args[0]
        )

    def test_exactly_enough_quota_passes(self) -> None:
        """The boundary case is allowed through."""
        _client.check_remaining_quota(
            {"RateLimit-Day-Remaining": "10"}, 10, MagicMock()
        )


class TestQuotaLogging:
    """Every call reports what quota is left and when the windows reset."""

    @staticmethod
    def _live() -> MagicMock:
        """A response carrying the headers observed live on 2026-07-30."""
        response = MagicMock(spec=requests.Response)
        response.status_code = 200
        response.headers = CaseInsensitiveDict(
            {
                "Ratelimit-Day-Limit": "500",
                "Ratelimit-Day-Remaining": "498",
                "Ratelimit-Day-Reset": "86400",
                "Ratelimit-Minute-Limit": "100",
                "Ratelimit-Minute-Remaining": "98",
                "Ratelimit-Minute-Reset": "60",
            }
        )
        return response

    def test_reports_both_windows_and_their_resets(self) -> None:
        """Quota left and seconds-to-reset appear for the day and the minute."""
        logger = MagicMock()
        _client.log_quota(self._live(), "https://x/v3/analytics/1", logger)

        message = str(logger.info.call_args)
        assert "day 498/500 left" in message
        assert "resets in 86400s" in message
        assert "minute 98/100 left" in message
        assert "resets in 60s" in message

    def test_says_nothing_when_no_headers_are_sent(self) -> None:
        """/v3/searches sends none, and an empty line would be noise."""
        response = MagicMock(spec=requests.Response)
        response.headers = CaseInsensitiveDict({})
        logger = MagicMock()
        _client.log_quota(response, "https://x/v3/searches", logger)
        logger.info.assert_not_called()

    def test_partial_headers_still_report_what_is_known(self) -> None:
        """A missing counter must not hide the one that is present."""
        response = MagicMock(spec=requests.Response)
        response.headers = CaseInsensitiveDict(
            {"Ratelimit-Day-Remaining": "12"}
        )
        logger = MagicMock()
        _client.log_quota(response, "https://x/v3/analytics/1", logger)
        assert "day 12/? left" in str(logger.info.call_args)

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_logged_once_per_call_not_once_per_run(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """The point is watching quota drain, so it runs on every request."""
        mock_get.return_value = self._live()
        logger = MagicMock()
        for _ in range(3):
            _client.request_with_retries("https://x", "token", {}, logger)
        quota_lines = [
            c for c in logger.info.call_args_list if "quota after" in str(c)
        ]
        assert len(quota_lines) == 3


class TestErrorParsers:
    """The two Meltwater error families need separate parsers."""

    def test_analytics_error_reads_the_object_map(self) -> None:
        """Analytics errors key their messages by parameter name."""
        response = _response(
            400,
            json_body={
                "message": "Validation Failed",
                "errors": {"start": ["not a valid ISO 8601 timestamp"]},
            },
        )
        described = _client.analytics_error(response)
        assert "Validation Failed" in described
        assert "start" in described
        assert "ISO 8601" in described

    def test_search_management_error_reads_the_array(self) -> None:
        """Search-management errors use an array, not an object map."""
        response = _response(
            404, json_body={"type": "NotFound", "errors": ["no such search"]}
        )
        described = _client.search_management_error(response)
        assert "NotFound" in described
        assert "no such search" in described

    def test_non_json_body_falls_back_to_text(self) -> None:
        """An HTML or empty error body does not crash the parser."""
        response = _response(502)
        response.json.side_effect = ValueError("no json")
        response.text = "<html>bad gateway</html>"
        assert "bad gateway" in _client.analytics_error(response)
        assert "bad gateway" in _client.search_management_error(response)

    def test_message_only_analytics_error(self) -> None:
        """An error with no field details still yields the message."""
        response = _response(403, json_body={"message": "Unauthorized"})
        assert _client.analytics_error(response) == "Unauthorized"
