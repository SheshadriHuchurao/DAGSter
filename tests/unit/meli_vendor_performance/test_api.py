"""In this module are tests for the module `_api`."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

import datetime
import email.utils
import logging
from typing import Any

import pytest
import requests

from sharkninja.meli_vendor_performance import _api, _constants
from tests.unit.meli_vendor_performance import _report

_WEEK_START = datetime.date(2026, 11, 23)
_LOGGER = logging.getLogger("test_meli_api")


class FakeResponse:
    """A stand-in for `requests.Response`."""

    def __init__(
        self,
        status_code: int,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        content: bytes | None = None,
    ) -> None:
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        if content is None:
            content = b"x" if body is not None else b""
        self.content = content

    def json(self) -> dict[str, Any]:
        """Returns the body. Raises `ValueError` if there is none."""
        if self._body is None:
            raise ValueError("No JSON body")
        return self._body


class FakeSession:
    """A stand-in for `requests.Session` with scripted answers."""

    def __init__(self) -> None:
        self.report_answers: list[FakeResponse | Exception] = []
        self.token_answers: list[FakeResponse | Exception] = [
            FakeResponse(200, {"access_token": "token-1"})
        ]
        self.report_requests: list[dict[str, Any]] = []
        self.token_requests: list[dict[str, Any]] = []

    def post(self, url: str, **kwargs: Any) -> FakeResponse:
        """Answers a token request, or raises a scripted exception."""
        assert url.endswith(_constants.TOKEN_PATH)
        self.token_requests.append(kwargs)
        answer = self.token_answers.pop(0)
        if not self.token_answers:
            self.token_answers.append(
                FakeResponse(200, {"access_token": "token-2"})
            )
        if isinstance(answer, Exception):
            raise answer
        return answer

    def get(self, url: str, **kwargs: Any) -> FakeResponse:
        """Answers a report request, or raises a scripted exception."""
        assert url.endswith(_constants.REPORT_PATH)
        self.report_requests.append(kwargs)
        answer = self.report_answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


class Sleeper:
    """Records the waits and does not wait."""

    def __init__(self) -> None:
        self.calls: list[float] = []

    def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


@pytest.fixture(name="session")
def fixture_session(monkeypatch: pytest.MonkeyPatch) -> FakeSession:
    """Makes `_api` use one scripted session and returns that session."""
    created = FakeSession()
    monkeypatch.setattr(_api.requests, "Session", lambda: created)
    monkeypatch.setattr(_api, "_RATE_LIMITER", _api._RateLimiter())
    return created


def _page(
    week_start: datetime.date,
    rows: int,
    total: int,
    offset: int = 0,
    limit: int = 100,
) -> FakeResponse:
    """Returns a page of the report with a number of product rows."""
    report = _report.make_report(week_start, product_count=rows)
    data = dict(report["data"])
    data["products"] = {"rows": report["products"]}
    body = {
        "status": "GENERATED",
        "data": data,
        "paging": {"total": total, "offset": offset, "limit": limit},
    }
    return FakeResponse(200, body)


def _fetch(sleeper: Sleeper) -> dict[str, Any]:
    return _api.fetch_weekly_report(
        "an-id", "a-secret", _WEEK_START, _LOGGER, sleeper
    )


def test_fetch_single_page(session: FakeSession) -> None:
    """Tests a report of one page, and the date and the headers sent."""
    session.report_answers = [_page(_WEEK_START, rows=2, total=2)]
    sleeper = Sleeper()
    report = _fetch(sleeper)
    assert report["total"] == 2
    assert [p["sku"] for p in report["products"]] == ["SKU-0", "SKU-1"]
    assert "products" not in report["data"]
    request = session.report_requests[0]
    assert request["params"]["date"] == "2026-11-30"
    assert request["params"]["offset"] == "0"
    assert request["headers"]["Authorization"] == "Bearer token-1"
    token_request = session.token_requests[0]
    assert token_request["data"]["grant_type"] == "client_credentials"


def test_fetch_several_pages(session: FakeSession) -> None:
    """Tests that the client fetches every page and joins the products."""
    session.report_answers = [
        _page(_WEEK_START, rows=2, total=3, offset=0, limit=2),
        _page(_WEEK_START, rows=1, total=3, offset=2, limit=2),
    ]
    report = _fetch(Sleeper())
    assert len(report["products"]) == 3
    offsets = [r["params"]["offset"] for r in session.report_requests]
    assert offsets == ["0", "2"]


def test_fetch_rejects_a_later_page_of_another_week(
    session: FakeSession,
) -> None:
    """Tests that the client checks the week of every page."""
    other_week = _WEEK_START - datetime.timedelta(days=7)
    session.report_answers = [
        _page(_WEEK_START, rows=2, total=3, offset=0, limit=2),
        _page(other_week, rows=1, total=3, offset=2, limit=2),
    ]
    with pytest.raises(_api.MeliApiError, match="week which starts on"):
        _fetch(Sleeper())


def test_fetch_fails_when_an_empty_page_comes_too_early(
    session: FakeSession,
) -> None:
    """Tests that an incomplete report is an error, not a success."""
    session.report_answers = [
        _page(_WEEK_START, rows=1, total=5, offset=0, limit=1),
        _page(_WEEK_START, rows=0, total=5, offset=1, limit=1),
    ]
    with pytest.raises(_api.MeliApiError, match="1 of 5 products"):
        _fetch(Sleeper())


def test_fetch_waits_while_report_is_generated(session: FakeSession) -> None:
    """Tests that a 202 answer makes the client wait and ask again."""
    session.report_answers = [
        FakeResponse(202, {"status": "REQUESTED"}),
        _page(_WEEK_START, rows=1, total=1),
    ]
    sleeper = Sleeper()
    report = _fetch(sleeper)
    assert len(report["products"]) == 1
    assert _constants.POLL_SECONDS in sleeper.calls


def test_fetch_gives_up_when_report_never_ready(
    session: FakeSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests that the client stops at the polling limit."""
    monkeypatch.setattr(_constants, "MAX_POLLS", 2)
    session.report_answers = [FakeResponse(202, {}), FakeResponse(202, {})]
    with pytest.raises(_api.ReportNotReadyError):
        _fetch(Sleeper())


def test_fetch_retries_and_honors_retry_after(session: FakeSession) -> None:
    """Tests a retry on 429, which waits as `Retry-After` says."""
    session.report_answers = [
        FakeResponse(429, {}, {"Retry-After": "11"}),
        FakeResponse(503, {}),
        _page(_WEEK_START, rows=1, total=1),
    ]
    sleeper = Sleeper()
    _fetch(sleeper)
    assert 11.0 in sleeper.calls
    assert 2.0 in sleeper.calls  # 2 ** 1, the backoff of the second attempt


def test_fetch_honors_retry_after_as_a_date(session: FakeSession) -> None:
    """Tests that `Retry-After` can be an HTTP date. A past date waits 0."""
    now = datetime.datetime.now(datetime.timezone.utc)
    later = email.utils.format_datetime(
        now + datetime.timedelta(seconds=30), usegmt=True
    )
    past = email.utils.format_datetime(
        now - datetime.timedelta(seconds=30), usegmt=True
    )
    session.report_answers = [
        FakeResponse(429, {}, {"Retry-After": later}),
        FakeResponse(429, {}, {"Retry-After": past}),
        _page(_WEEK_START, rows=1, total=1),
    ]
    sleeper = Sleeper()
    _fetch(sleeper)
    assert any(25 < call <= 30 for call in sleeper.calls)
    assert 0.0 in sleeper.calls


def test_fetch_ignores_a_retry_after_it_cannot_read(
    session: FakeSession,
) -> None:
    """Tests that a bad `Retry-After` falls back to the backoff."""
    session.report_answers = [
        FakeResponse(503, {}, {"Retry-After": "soon"}),
        _page(_WEEK_START, rows=1, total=1),
    ]
    sleeper = Sleeper()
    _fetch(sleeper)
    assert 1.0 in sleeper.calls  # 2 ** 0, the backoff of the first attempt


def test_fetch_gets_one_new_token_after_401(session: FakeSession) -> None:
    """Tests that a 401 answer gets a new token."""
    session.report_answers = [
        FakeResponse(401, {}),
        _page(_WEEK_START, rows=1, total=1),
    ]
    _fetch(Sleeper())
    headers = [r["headers"]["Authorization"] for r in session.report_requests]
    assert headers == ["Bearer token-1", "Bearer token-2"]


def test_fetch_gets_a_new_token_after_the_retries_are_used(
    session: FakeSession,
) -> None:
    """Tests that a 401 after four 503 answers still gets a new token."""
    session.report_answers = [
        *[FakeResponse(503, {}) for _ in range(_constants.MAX_RETRIES)],
        FakeResponse(401, {}),
        _page(_WEEK_START, rows=1, total=1),
    ]
    report = _fetch(Sleeper())
    assert len(report["products"]) == 1
    headers = [r["headers"]["Authorization"] for r in session.report_requests]
    assert headers[-1] == "Bearer token-2"


def test_fetch_retries_a_timeout(session: FakeSession) -> None:
    """Tests that the client retries a timeout with a backoff."""
    session.report_answers = [
        requests.Timeout("a-secret"),
        _page(_WEEK_START, rows=1, total=1),
    ]
    sleeper = Sleeper()
    report = _fetch(sleeper)
    assert len(report["products"]) == 1
    assert 1.0 in sleeper.calls  # 2 ** 0, the backoff of the first attempt


def test_fetch_gives_up_after_connection_errors(
    session: FakeSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests that the client stops at the retry limit.

    The error message does not repeat the exception text.
    """
    monkeypatch.setattr(_constants, "MAX_RETRIES", 1)
    session.report_answers = [
        requests.ConnectionError("a-secret"),
        requests.ConnectionError("a-secret"),
    ]
    with pytest.raises(_api.MeliApiError, match="ConnectionError") as error:
        _fetch(Sleeper())
    assert "a-secret" not in str(error.value)


def test_token_request_is_retried_on_a_temporary_status(
    session: FakeSession,
) -> None:
    """Tests that the client retries a token request after a 503 answer."""
    session.token_answers = [
        FakeResponse(503, {}, {"Retry-After": "7"}),
        FakeResponse(200, {"access_token": "token-1"}),
    ]
    session.report_answers = [_page(_WEEK_START, rows=1, total=1)]
    sleeper = Sleeper()
    _fetch(sleeper)
    assert 7.0 in sleeper.calls
    assert len(session.token_requests) == 2


def test_token_request_with_a_body_which_is_not_json(
    session: FakeSession,
) -> None:
    """Tests that a token answer which is not JSON reports its status."""
    session.token_answers = [FakeResponse(400, None, content=b"<html>")]
    with pytest.raises(_api.MeliApiError, match="HTTP 400") as error:
        _fetch(Sleeper())
    assert "<html>" not in str(error.value)


def test_fetch_fails_after_repeated_401(session: FakeSession) -> None:
    """Tests that a second 401 is an error."""
    session.report_answers = [FakeResponse(401, {}), FakeResponse(401, {})]
    with pytest.raises(_api.MeliApiError, match="HTTP 401"):
        _fetch(Sleeper())


def test_fetch_error_does_not_echo_body(session: FakeSession) -> None:
    """Tests that an error message holds the status and not the body."""
    session.report_answers = [FakeResponse(404, {"secret": "SALES-DATA"})]
    with pytest.raises(_api.MeliApiError) as error:
        _fetch(Sleeper())
    assert "404" in str(error.value)
    assert "SALES-DATA" not in str(error.value)


def test_fetch_gives_up_after_retries(
    session: FakeSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests that the client stops at the retry limit."""
    monkeypatch.setattr(_constants, "MAX_RETRIES", 1)
    session.report_answers = [FakeResponse(500, {}), FakeResponse(500, {})]
    with pytest.raises(_api.MeliApiError, match="HTTP 500"):
        _fetch(Sleeper())


def test_fetch_unexpected_success_status(session: FakeSession) -> None:
    """Tests that a 204 answer without a body is an unexpected status."""
    session.report_answers = [FakeResponse(204)]
    with pytest.raises(_api.MeliApiError, match="unexpected HTTP 204"):
        _fetch(Sleeper())


def test_fetch_keeps_polling_on_a_202_without_body(
    session: FakeSession,
) -> None:
    """Tests that a 202 answer needs no JSON body."""
    session.report_answers = [
        FakeResponse(202),
        _page(_WEEK_START, rows=1, total=1),
    ]
    report = _fetch(Sleeper())
    assert len(report["products"]) == 1


def test_fetch_fails_on_a_200_without_json(session: FakeSession) -> None:
    """Tests that a 200 answer without JSON is an error with no body shown."""
    session.report_answers = [FakeResponse(200)]
    with pytest.raises(_api.MeliApiError, match="without a JSON body"):
        _fetch(Sleeper())


def test_token_failure_does_not_leak_credentials(
    session: FakeSession,
) -> None:
    """Tests that a failed token request reports status and code only."""
    session.token_answers = [
        FakeResponse(400, {"error": "invalid_client", "message": "a-secret"})
    ]
    with pytest.raises(_api.MeliApiError) as error:
        _fetch(Sleeper())
    message = str(error.value)
    assert "HTTP 400" in message
    assert "invalid_client" in message
    assert "a-secret" not in message
    assert "an-id" not in message


def test_fetch_rejects_a_day_which_is_not_monday() -> None:
    """Tests that the week must start on a Monday."""
    with pytest.raises(ValueError, match="not a Monday"):
        _api.fetch_weekly_report(
            "an-id",
            "a-secret",
            datetime.date(2026, 11, 24),
            _LOGGER,
            Sleeper(),
        )


def test_fetch_rejects_a_report_of_another_week(session: FakeSession) -> None:
    """Tests that a report of a different week is an error."""
    other_week = datetime.date(2026, 11, 16)
    session.report_answers = [_page(other_week, rows=1, total=1)]
    with pytest.raises(_api.MeliApiError, match="2026-11-16"):
        _fetch(Sleeper())


def test_requests_are_spaced(session: FakeSession) -> None:
    """Tests that the client waits between requests."""
    session.report_answers = [_page(_WEEK_START, rows=1, total=1)]
    sleeper = Sleeper()
    _fetch(sleeper)
    # The token request and the report request start within three seconds.
    assert any(
        0 < call <= _constants.MIN_SECONDS_BETWEEN_REQUESTS
        for call in sleeper.calls
    )


def test_requests_of_two_fetches_share_the_rate_limit(
    session: FakeSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests that a second fetch waits for the turn of the first."""
    monkeypatch.setattr(
        _api, "_RATE_LIMITER", _api._RateLimiter(lambda: 100.0)
    )
    session.report_answers = [
        _page(_WEEK_START, rows=1, total=1),
        _page(_WEEK_START, rows=1, total=1),
    ]
    sleeper = Sleeper()
    _fetch(sleeper)
    _fetch(sleeper)
    # The clock stands still. Only the very first request does not wait.
    waits = [c for c in sleeper.calls if c == 3.0]
    assert len(waits) == 3
