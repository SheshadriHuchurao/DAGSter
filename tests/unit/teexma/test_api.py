"""Unit tests for the TEEXMA API client."""

# pylint: disable=protected-access

import contextlib
import logging
import urllib.parse
from collections.abc import Iterator
from typing import Any
from unittest import mock

import pytest
import requests

from sharkninja.teexma import _api, _constants

_LOGGER = logging.getLogger(__name__)


def _response(status: int, body: Any = None) -> mock.MagicMock:
    response = mock.MagicMock()
    response.status_code = status
    response.json.return_value = body
    return response


@contextlib.contextmanager
def _patched_session() -> Iterator[mock.MagicMock]:
    with mock.patch.object(_api.requests, "Session") as session_cls:
        yield session_cls.return_value


def _client() -> _api.Client:
    return _api.Client("user", "secret", _LOGGER)


def _login_ok() -> mock.MagicMock:
    return _response(200, {"response": {"token": "token-1", "info2FA": None}})


class TestChunkIds:
    """``chunk_ids`` keeps every request URL under the limit."""

    def test_every_url_fits_and_covers_all_ids(self) -> None:
        """Every request URL stays within the limit.

        The requests cover every pair of object and attribute ids.
        """
        object_ids = list(range(10_000_000, 10_000_075))
        attribute_ids = list(range(30_000, 30_120))

        seen: set[tuple[int, int]] = set()
        for object_chunk, attribute_chunk in _api.chunk_ids(
            object_ids, attribute_ids
        ):
            query = urllib.parse.urlencode(
                [("objectIds", str(i)) for i in object_chunk]
                + [("attributeIds", str(i)) for i in attribute_chunk]
            )
            url = f"{_constants.VALUES_ENDPOINT}?{query}"
            assert len(url) <= _constants.MAX_URL_LENGTH
            assert len(object_chunk) <= _constants.MAX_OBJECTS_PER_REQUEST
            seen.update((o, a) for o in object_chunk for a in attribute_chunk)
        assert seen == {(o, a) for o in object_ids for a in attribute_ids}

    def test_no_ids_gives_no_chunks(self) -> None:
        """No object ids give no chunks."""
        assert not list(_api.chunk_ids([], [1, 2]))


class TestClient:
    """The client logs in, retries, and fails with clear errors."""

    def test_missing_credentials_raise(self) -> None:
        """A missing username raises a clear error."""
        with pytest.raises(_api.TeexmaError, match="TEEXMA_USERNAME"):
            _api.Client(None, "secret", _LOGGER)

    def test_login_failure_reports_label_without_password(self) -> None:
        """A failed login reports the status and label only."""
        client = _client()
        with _patched_session() as session:
            session.post.return_value = _response(
                400,
                {"StatusCode": 400, "ErrorLabelKey": "AUTHENTICATION_FAILED"},
            )
            with pytest.raises(_api.TeexmaError) as error:
                client.login()
        assert "AUTHENTICATION_FAILED" in str(error.value)
        assert "secret" not in str(error.value)

    def test_login_retries_transient_errors(self) -> None:
        """The client retries a login after a network error or a 5xx."""
        client = _client()
        with _patched_session() as session, mock.patch.object(
            _api.time, "sleep"
        ):
            session.post.side_effect = [
                requests.ConnectionError(),
                _response(503),
                _login_ok(),
            ]
            client.login()
        assert session.post.call_count == _constants.MAX_LOGIN_ATTEMPTS
        assert client._token == "token-1"

    def test_login_stops_after_attempt_limit(self) -> None:
        """A login that keeps getting 429 stops after the attempt limit."""
        client = _client()
        with _patched_session() as session, mock.patch.object(
            _api.time, "sleep"
        ):
            session.post.return_value = _response(429)
            with pytest.raises(_api.TeexmaError, match="429"):
                client.login()
        assert session.post.call_count == _constants.MAX_LOGIN_ATTEMPTS

    def test_login_does_not_retry_rejected_credentials(self) -> None:
        """Rejected credentials fail at once, without retries."""
        client = _client()
        with _patched_session() as session:
            session.post.return_value = _response(400)
            with pytest.raises(_api.TeexmaError, match="400"):
                client.login()
        assert session.post.call_count == 1

    def test_failed_login_is_not_sent_again(self) -> None:
        """After rejected credentials, later calls raise without a new login."""
        client = _client()
        with _patched_session() as session:
            session.post.return_value = _response(400)
            for _ in range(2):
                with pytest.raises(_api.TeexmaError, match="400"):
                    client.get_list("https://example/x")
        assert session.post.call_count == 1

    def test_failed_relogin_is_not_sent_again(self) -> None:
        """A failed re-login after a 401 stops later calls without new logins."""
        client = _client()
        with _patched_session() as session:
            session.post.side_effect = [_login_ok(), _response(400)]
            session.get.return_value = _response(401)
            for _ in range(2):
                with pytest.raises(_api.TeexmaError, match="400"):
                    client.get_list("https://example/x")
        assert session.post.call_count == 2

    def test_401_after_transient_failures_still_gets_the_data(self) -> None:
        """A 401 does not use a retry, so the request runs with the new token."""
        client = _client()
        with _patched_session() as session, mock.patch.object(
            _api.time, "sleep"
        ):
            session.post.return_value = _login_ok()
            failures = [_response(503)] * (_constants.MAX_RETRIES - 1)
            session.get.side_effect = [
                *failures,
                _response(401),
                _response(200, [{"id": 1}]),
            ]
            assert client.get_list("https://example/x") == [{"id": 1}]

    def test_login_with_mfa_raises(self) -> None:
        """An account that needs MFA raises."""
        client = _client()
        with _patched_session() as session:
            session.post.return_value = _response(
                200, {"response": {"token": None, "info2FA": {"x": 1}}}
            )
            with pytest.raises(_api.TeexmaError, match="MFA"):
                client.login()

    @pytest.mark.parametrize("body", [None, [], {"response": ["x"]}])
    def test_malformed_login_body_raises_and_is_not_sent_again(
        self, body: Any
    ) -> None:
        """A login body that is not an object raises a TEEXMA error once."""
        client = _client()
        with _patched_session() as session:
            session.post.return_value = _response(200, body)
            for _ in range(2):
                with pytest.raises(_api.TeexmaError, match="unexpected"):
                    client.login()
        assert session.post.call_count == 1

    def test_get_does_not_wait_after_final_attempt(self) -> None:
        """A GET that keeps failing waits only between attempts."""
        client = _client()
        with _patched_session() as session, mock.patch.object(
            _api.time, "sleep"
        ) as sleep:
            session.post.return_value = _login_ok()
            session.get.return_value = _response(503)
            with pytest.raises(_api.TeexmaError, match="failed after"):
                client.get_list("https://example/x")
        assert session.get.call_count == _constants.MAX_RETRIES
        assert sleep.call_count == _constants.MAX_RETRIES - 1

    def test_get_logs_in_again_on_401(self) -> None:
        """An expired token causes one new login."""
        client = _client()
        with _patched_session() as session:
            session.post.return_value = _login_ok()
            session.get.side_effect = [
                _response(401),
                _response(200, [{"id": 1}]),
            ]
            assert client.get_list("https://example/x") == [{"id": 1}]
        assert session.post.call_count == 2

    def test_repeated_401_stops_after_relogin_limit(self) -> None:
        """A token that keeps failing stops the run instead of many logins."""
        client = _client()
        with _patched_session() as session:
            session.post.return_value = _login_ok()
            session.get.return_value = _response(401)
            with pytest.raises(_api.TeexmaError, match="rejected"):
                client.get_list("https://example/x")
        assert session.post.call_count == 1 + _constants.MAX_RELOGINS

    def test_get_retries_on_429_and_connection_error(self) -> None:
        """The client retries requests after a 429 or a connection error."""
        client = _client()
        with _patched_session() as session, mock.patch.object(
            _api.time, "sleep"
        ):
            session.post.return_value = _login_ok()
            session.get.side_effect = [
                _response(429),
                requests.ConnectionError(),
                _response(200, []),
            ]
            assert not client.get_list("https://example/x")
        assert session.get.call_count == 3

    def test_get_raises_on_403(self) -> None:
        """A forbidden request raises with the status."""
        client = _client()
        with _patched_session() as session:
            session.post.return_value = _login_ok()
            session.get.return_value = _response(403, None)
            session.get.return_value.json.side_effect = ValueError
            with pytest.raises(_api.TeexmaError, match="403"):
                client.get_list("https://example/x")

    def test_read_values_without_data_raises(self) -> None:
        """A values response without ``data`` stops the run."""
        client = _client()
        with _patched_session() as session:
            session.post.return_value = _login_ok()
            session.get.return_value = _response(200, {"objects": []})
            with pytest.raises(_api.TeexmaError, match="data"):
                list(client.read_values([1], [2]))

    def test_read_values_yields_data_items(self) -> None:
        """Values come from the data list of the response."""
        client = _client()
        with _patched_session() as session:
            session.post.return_value = _login_ok()
            session.get.return_value = _response(
                200, {"data": [{"idObject": 1, "idAttribute": 2}]}
            )
            values = list(client.read_values([1], [2]))
        assert values == [{"idObject": 1, "idAttribute": 2}]


class TestParallel:
    """The client reads values in parallel.

    The client skips the login when another thread already renewed the token.
    """

    def test_read_values_returns_every_chunk(self) -> None:
        """The client reads every chunk.

        read_values returns a value for every object id.
        """
        client = _client()
        object_ids = list(range(10_000_000, 10_000_100))
        with _patched_session() as session:
            session.post.return_value = _login_ok()
            session.get.side_effect = lambda url, params, **_: _response(
                200,
                {
                    "data": [
                        {"idObject": int(v), "idAttribute": 1}
                        for k, v in params
                        if k == "objectIds"
                    ]
                },
            )
            values = list(client.read_values(object_ids, [1]))
        assert sorted(v["idObject"] for v in values) == object_ids

    def test_stale_token_does_not_log_in_again(self) -> None:
        """A thread with an old token reuses the new one."""
        client = _client()
        client._token = "new-token"
        with _patched_session() as session:
            client._login_again("old-token")
        session.post.assert_not_called()
        assert client._relogins == 0


def test_list_objects_many_keeps_order() -> None:
    """Object lists of several types return in the requested order."""
    client = _client()
    with _patched_session() as session:
        session.post.return_value = _login_ok()
        session.get.side_effect = lambda url, params, **_: _response(
            200, {"objects": [{"id": int(params[0][1])}]}
        )
        lists = client.list_objects_many([7, 3, 9])
    assert lists == [[{"id": 7}], [{"id": 3}], [{"id": 9}]]
