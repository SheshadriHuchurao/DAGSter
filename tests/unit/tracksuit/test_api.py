"""Unit tests for sharkninja.tracksuit._api."""

# Tests exercise protected helpers of the module directly.
# pylint: disable=protected-access

import base64
import datetime
import json
import logging
import threading
from collections.abc import Iterator
from typing import Any
from unittest import mock

import pytest
import requests

from sharkninja.tracksuit import _api, _constants, _requests

TOKEN = "fake-tracksuit-token"
PATH = "/category-views/117463/funnel"


def _response(
    status: int,
    body: Any = None,
    headers: dict[str, str] | None = None,
    text: str = "",
) -> mock.MagicMock:
    """A fake requests response."""
    response = mock.MagicMock()
    response.status_code = status
    response.headers = headers or {}
    response.text = text
    if body is None:
        response.json.side_effect = ValueError("no JSON")
    else:
        response.json.return_value = body
    return response


def _jwt(claims: dict[str, Any]) -> str:
    """A fake unsigned JWT that carries the claims."""

    def encode(part: dict[str, Any]) -> str:
        raw = base64.urlsafe_b64encode(json.dumps(part).encode()).decode()
        return raw.rstrip("=")

    return f"{encode({'alg': 'none'})}.{encode(claims)}.fake-signature"


@pytest.fixture(name="mock_get")
def fixture_mock_get() -> Iterator[mock.MagicMock]:
    """requests.get as the client calls it."""
    with mock.patch("sharkninja.tracksuit._api.requests.get") as mock_get:
        yield mock_get


@pytest.fixture(name="mock_sleep")
def fixture_mock_sleep() -> Iterator[mock.MagicMock]:
    """The backoff sleep, with no jitter and no pacing."""
    with (
        mock.patch("sharkninja.tracksuit._api.time.sleep") as mock_sleep,
        mock.patch(
            "sharkninja.tracksuit._api.random.uniform", return_value=0.0
        ),
        mock.patch("sharkninja.tracksuit._api._Pacer.wait"),
    ):
        yield mock_sleep


@pytest.fixture(name="client")
def fixture_client() -> _api.Client:
    """A client with a fake token."""
    return _api.Client(TOKEN, logging.getLogger("tracksuit-test"))


@pytest.mark.usefixtures("mock_sleep")
class TestGet:
    """Tests for Client.get."""

    def test_sends_the_token_without_a_bearer_prefix(
        self, client: _api.Client, mock_get: mock.MagicMock
    ) -> None:
        """Tracksuit answers a Bearer prefix with a 403."""
        mock_get.return_value = _response(200, {"items": []})
        client.get(PATH, [("smoothing", "3mo")])
        _, kwargs = mock_get.call_args
        assert mock_get.call_args.args[0] == f"{_constants.API_BASE_URL}{PATH}"
        assert kwargs["headers"]["Authorization"] == TOKEN
        assert kwargs["params"] == [("smoothing", "3mo")]
        assert kwargs["timeout"] == _constants.REQUEST_TIMEOUT_SECONDS

    def test_uses_the_given_timeout(self, mock_get: mock.MagicMock) -> None:
        """A schedule tick sets a shorter timeout."""
        mock_get.return_value = _response(200, {"items": []})
        client = _api.Client(
            TOKEN, logging.getLogger("tracksuit-test"), timeout_seconds=15
        )
        client.get(PATH)
        assert mock_get.call_args.kwargs["timeout"] == 15

    def test_rejects_an_empty_token(self) -> None:
        """An unset environment variable fails before any call."""
        with pytest.raises(ValueError, match=_constants.TOKEN_ENV_VAR):
            _api.Client("", logging.getLogger("tracksuit-test"))

    def test_joins_the_items_of_every_page(
        self, client: _api.Client, mock_get: mock.MagicMock
    ) -> None:
        """The next_token of each page fetches the next one."""
        mock_get.side_effect = [
            _response(200, {"items": [1, 2], "next_token": "t1", "x": 1}),
            _response(200, {"items": [3], "next_token": None}),
        ]
        body = client.get(PATH, [("smoothing", "3mo")])
        assert body == {"items": [1, 2, 3], "x": 1}
        assert mock_get.call_args.kwargs["params"] == [
            ("smoothing", "3mo"),
            ("next_token", "t1"),
        ]

    def test_stops_an_endless_paging_loop(
        self, client: _api.Client, mock_get: mock.MagicMock
    ) -> None:
        """A page that always has a next token fails the call."""
        mock_get.side_effect = lambda *_, **__: _response(
            200, {"items": [1], "next_token": "again"}
        )
        with pytest.raises(_api.TracksuitError, match="more than"):
            client.get(PATH)
        assert mock_get.call_count == _constants.MAX_PAGES

    def test_returns_an_empty_body_for_an_unreleased_wave(
        self, client: _api.Client, mock_get: mock.MagicMock
    ) -> None:
        """Tracksuit answers a future window with no items and no period."""
        mock_get.return_value = _response(
            200, {"items": [], "resolved_period": None, "next_token": None}
        )
        assert client.get(PATH) == {"items": [], "resolved_period": None}

    @pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
    def test_retries_a_rate_limit_or_server_error(
        self,
        client: _api.Client,
        mock_get: mock.MagicMock,
        mock_sleep: mock.MagicMock,
        status: int,
    ) -> None:
        """The client retries a temporary error after a backoff."""
        mock_get.side_effect = [
            _response(status, {"message": "slow down"}),
            _response(200, {"items": [1]}),
        ]
        assert client.get(PATH) == {"items": [1]}
        mock_sleep.assert_called_once_with(2.0)

    @pytest.mark.parametrize(
        "error",
        [
            requests.ConnectionError("reset"),
            requests.Timeout("slow"),
            requests.exceptions.ChunkedEncodingError("cut"),
        ],
    )
    def test_retries_a_network_error(
        self,
        client: _api.Client,
        mock_get: mock.MagicMock,
        error: Exception,
    ) -> None:
        """The client retries after a dropped connection or a timeout."""
        mock_get.side_effect = [error, _response(200, {"items": [1]})]
        assert client.get(PATH) == {"items": [1]}

    def test_backoff_doubles_and_is_capped(
        self,
        client: _api.Client,
        mock_get: mock.MagicMock,
        mock_sleep: mock.MagicMock,
    ) -> None:
        """Waits double each attempt, up to the cap, then the call fails."""
        mock_get.return_value = _response(503, {"message": "down"})
        with pytest.raises(_api.TracksuitError, match="failed 5 times"):
            client.get(PATH)
        assert mock_get.call_count == _constants.MAX_ATTEMPTS
        assert mock_sleep.call_args_list == [
            mock.call(2.0),
            mock.call(4.0),
            mock.call(8.0),
            mock.call(16.0),
        ]

    def test_caps_the_backoff(
        self, mock_get: mock.MagicMock, mock_sleep: mock.MagicMock
    ) -> None:
        """No wait is longer than the cap, with the jitter too."""
        client = _api.Client(
            TOKEN, logging.getLogger("tracksuit-test"), max_attempts=7
        )
        mock_get.return_value = _response(429, {"message": "busy"})
        with (
            mock.patch(
                "sharkninja.tracksuit._api.random.uniform", return_value=1.0
            ),
            pytest.raises(_api.TracksuitError),
        ):
            client.get(PATH)
        assert max(c.args[0] for c in mock_sleep.call_args_list) == (
            _constants.MAX_BACKOFF_SECONDS
        )

    def test_keeps_the_api_message_after_the_last_retry(
        self, client: _api.Client, mock_get: mock.MagicMock
    ) -> None:
        """The final error has the API message and the request id."""
        mock_get.return_value = _response(
            503, {"message": "busy"}, headers={"x-amzn-RequestId": "req-1"}
        )
        with pytest.raises(_api.TracksuitError, match="busy.*req-1"):
            client.get(PATH)

    @pytest.mark.parametrize(
        ("status", "body", "expected"),
        [
            (401, {"message": "Unauthorized"}, "has expired"),
            (403, {"Message": "User is not authorized"}, "Bearer prefix"),
            (
                422,
                {"code": "422", "message": "Unknown funnel metric(s)"},
                "Unknown funnel metric",
            ),
            (400, {"message": "Invalid smoothing value"}, "Invalid smoothing"),
            (404, None, "Not Found"),
        ],
    )
    def test_fails_at_once_on_a_client_error(
        self, mock_get: mock.MagicMock, status: int, body: Any, expected: str
    ) -> None:
        """The client does not retry a client error. The message says why."""
        mock_get.return_value = _response(
            status,
            body,
            headers={"x-amzn-RequestId": "fake-request-id"},
            text="Not Found",
        )
        client = _api.Client(TOKEN, logging.getLogger("tracksuit-test"))
        with pytest.raises(_api.TracksuitError, match=expected) as error:
            client.get(PATH)
        assert mock_get.call_count == 1
        assert "fake-request-id" in str(error.value)
        assert str(status) in str(error.value)

    def test_never_puts_the_token_in_errors_or_logs(
        self,
        client: _api.Client,
        mock_get: mock.MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The client sends the token only in the request header."""
        mock_get.side_effect = [
            _response(429, {"message": "busy"}),
            _response(401, {"message": "Unauthorized"}),
        ]
        with caplog.at_level(logging.DEBUG):
            with pytest.raises(_api.TracksuitError) as error:
                client.get(PATH)
        assert TOKEN not in str(error.value)
        assert TOKEN not in caplog.text
        assert "Retrying Tracksuit" in caplog.text

    @pytest.mark.parametrize("body", [None, ["a", "list"]])
    def test_fails_on_a_body_that_is_not_an_object(
        self, client: _api.Client, mock_get: mock.MagicMock, body: Any
    ) -> None:
        """A 200 must carry a JSON object."""
        mock_get.return_value = _response(200, body)
        with pytest.raises(_api.TracksuitError, match="did not return"):
            client.get(PATH)


@pytest.mark.usefixtures("mock_sleep")
class TestFetch:
    """Tests for Client.fetch."""

    def test_returns_bodies_in_call_order(
        self, client: _api.Client, mock_get: mock.MagicMock
    ) -> None:
        """The bodies are in call order, not in the order they finish."""
        calls = [
            _requests.view_details(view_id) for view_id in ("1", "2", "3")
        ]
        mock_get.side_effect = lambda url, **_: _response(
            200, {"id": url.rsplit("/", 1)[-1]}
        )
        bodies = client.fetch(calls)
        assert [body["id"] for body in bodies] == ["1", "2", "3"]

    def test_raises_the_first_failure(
        self, client: _api.Client, mock_get: mock.MagicMock
    ) -> None:
        """A failed call fails the whole fetch."""
        calls = [_requests.view_details(view_id) for view_id in ("1", "2")]
        mock_get.side_effect = lambda url, **_: (
            _response(403, {"Message": "denied"})
            if url.endswith("/2")
            else _response(200, {"id": "1"})
        )
        with pytest.raises(_api.TracksuitError, match="denied"):
            client.fetch(calls)

    def test_a_later_failure_stops_the_queued_calls(
        self, client: _api.Client, mock_get: mock.MagicMock
    ) -> None:
        """A failure stops the queue while an earlier call still runs."""
        calls = [_requests.view_details(str(view_id)) for view_id in range(20)]
        started: list[str] = []
        release = threading.Event()

        def get(url: str, **_: Any) -> mock.MagicMock:
            view_id = url.rsplit("/", 1)[-1]
            if view_id == "0":
                release.wait(timeout=0.5)
                return _response(200, {"id": view_id})
            if view_id == "1":
                return _response(403, {"Message": "denied"})
            started.append(view_id)
            return _response(200, {"id": view_id})

        mock_get.side_effect = get
        with pytest.raises(_api.TracksuitError, match="denied"):
            client.fetch(calls, workers=2)
        release.set()
        assert len(started) <= 2


class TestTokenExpiresAt:
    """Tests for token_expires_at."""

    def test_reads_the_exp_claim(self) -> None:
        """The expiry is the exp claim, in UTC."""
        expires = datetime.datetime(2027, 11, 19, 16, 0, tzinfo=datetime.UTC)
        token = _jwt({"exp": int(expires.timestamp()), "role": "fake"})
        assert _api.token_expires_at(token) == expires

    @pytest.mark.parametrize(
        "token",
        [
            "fake-not-a-jwt",
            "a.!!!.c",
            _jwt({"role": "fake"}),
            _jwt({"exp": "x"}),
        ],
    )
    def test_is_none_when_there_is_no_expiry(self, token: str) -> None:
        """A token with no readable expiry gives None."""
        assert _api.token_expires_at(token) is None


class TestPacer:
    """Tests for _Pacer."""

    @mock.patch("sharkninja.tracksuit._api.time.sleep")
    @mock.patch("sharkninja.tracksuit._api.time.monotonic")
    def test_spaces_calls_by_the_gap(
        self, mock_monotonic: mock.MagicMock, mock_sleep: mock.MagicMock
    ) -> None:
        """The second call waits for what is left of the gap."""
        mock_monotonic.side_effect = [10.0, 10.1, 10.5]
        pacer = _api._Pacer(2.0)
        pacer.wait()
        pacer.wait()
        mock_sleep.assert_called_once()
        assert mock_sleep.call_args.args[0] == pytest.approx(0.4)

    @mock.patch("sharkninja.tracksuit._api.time.sleep")
    @mock.patch("sharkninja.tracksuit._api.time.monotonic")
    def test_does_not_wait_after_a_long_gap(
        self, mock_monotonic: mock.MagicMock, mock_sleep: mock.MagicMock
    ) -> None:
        """A call after a long pause starts immediately."""
        mock_monotonic.side_effect = [10.0, 20.0, 20.0]
        pacer = _api._Pacer(2.0)
        pacer.wait()
        pacer.wait()
        mock_sleep.assert_not_called()
