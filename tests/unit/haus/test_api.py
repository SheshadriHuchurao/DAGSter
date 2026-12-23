"""Unit tests for sharkninja.haus._api."""

# Tests exercise the module's protected helpers (_request_with_retries,
# _MAX_RETRIES) directly, as is conventional for unit tests in this repo.
# pylint: disable=protected-access

from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.haus import _api, _constants


class TestRequestWithRetries:
    """Tests for _request_with_retries."""

    @patch("sharkninja.haus._api.time.sleep")
    @patch("sharkninja.haus._api.requests.get")
    def test_returns_on_success(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Returns the response immediately on a 200."""
        mock_get.return_value.status_code = 200
        response = _api._request_with_retries(
            "https://example.com", MagicMock(), {}, MagicMock()
        )
        assert response.status_code == 200
        assert mock_get.call_count == 1

    @patch("sharkninja.haus._api.time.sleep")
    @patch("sharkninja.haus._api.requests.get")
    def test_retries_on_429_then_succeeds(
        self, mock_get: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """Retries after a 429 and honors the Retry-After header."""
        resp_429 = MagicMock()
        resp_429.status_code = 429
        resp_429.headers = {"Retry-After": "7"}
        resp_200 = MagicMock()
        resp_200.status_code = 200
        mock_get.side_effect = [resp_429, resp_200]

        response = _api._request_with_retries(
            "https://example.com", MagicMock(), {}, MagicMock()
        )
        assert response.status_code == 200
        assert mock_get.call_count == 2
        mock_sleep.assert_called_once_with(7)

    @patch("sharkninja.haus._api.time.sleep")
    @patch("sharkninja.haus._api.requests.get")
    def test_retries_on_500_with_backoff(
        self, mock_get: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """Retries after a 5xx using exponential backoff when no Retry-After."""
        resp_500 = MagicMock()
        resp_500.status_code = 500
        resp_500.headers = {}
        resp_200 = MagicMock()
        resp_200.status_code = 200
        mock_get.side_effect = [resp_500, resp_200]

        response = _api._request_with_retries(
            "https://example.com", MagicMock(), {}, MagicMock()
        )
        assert response.status_code == 200
        # Backoff is 2 ** attempt with attempt starting at 0 -> first wait is 1s.
        mock_sleep.assert_called_once_with(1)

    @patch("sharkninja.haus._api.time.sleep")
    @patch("sharkninja.haus._api.requests.get")
    def test_returns_last_error_after_max_retries(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Returns the error response after exhausting retries."""
        resp = MagicMock()
        resp.status_code = 503
        resp.headers = {}
        mock_get.return_value = resp

        response = _api._request_with_retries(
            "https://example.com", MagicMock(), {}, MagicMock()
        )
        assert response.status_code == 503
        assert mock_get.call_count == _api._MAX_RETRIES


class TestListExperimentIds:
    """Tests for list_experiment_ids."""

    @patch("sharkninja.haus._api._request_with_retries")
    def test_returns_data_list(self, mock_request: MagicMock) -> None:
        """Returns the `data` list from the response body."""
        mock_request.return_value.json.return_value = {"data": [1, 2, 3]}
        result = _api.list_experiment_ids(MagicMock(), "org", MagicMock())
        assert result == [1, 2, 3]

    @patch("sharkninja.haus._api._request_with_retries")
    def test_missing_data_returns_empty(self, mock_request: MagicMock) -> None:
        """A body with no `data` key yields an empty list, not an error."""
        mock_request.return_value.json.return_value = {}
        assert _api.list_experiment_ids(MagicMock(), "org", MagicMock()) == []

    @patch("sharkninja.haus._api._request_with_retries")
    def test_null_data_returns_empty(self, mock_request: MagicMock) -> None:
        """A body with `data: null` yields an empty list, not a TypeError."""
        mock_request.return_value.json.return_value = {"data": None}
        assert _api.list_experiment_ids(MagicMock(), "org", MagicMock()) == []


class TestFetchExperimentResult:
    """Tests for fetch_experiment_result."""

    @patch("sharkninja.haus._api._request_with_retries")
    def test_returns_inner_data_object(self, mock_request: MagicMock) -> None:
        """Returns the inner `data` object."""
        mock_request.return_value.status_code = 200
        mock_request.return_value.json.return_value = {
            "data": {"experiment_id": "42", "name": "Spring Lift"}
        }
        record = _api.fetch_experiment_result(
            MagicMock(), "org", "42", MagicMock()
        )
        assert record is not None
        assert record["name"] == "Spring Lift"

    @patch("sharkninja.haus._api._request_with_retries")
    def test_injects_experiment_id_when_absent(
        self, mock_request: MagicMock
    ) -> None:
        """experiment_id is set from the path id when the body omits it."""
        mock_request.return_value.status_code = 200
        mock_request.return_value.json.return_value = {"data": {"name": "x"}}
        record = _api.fetch_experiment_result(
            MagicMock(), "org", "99", MagicMock()
        )
        assert record is not None
        assert record["experiment_id"] == "99"

    @patch("sharkninja.haus._api._request_with_retries")
    def test_404_returns_none(self, mock_request: MagicMock) -> None:
        """An experiment with no results yet (404) is skipped, not raised."""
        mock_request.return_value.status_code = 404
        record = _api.fetch_experiment_result(
            MagicMock(), "org", "no-results", MagicMock()
        )
        assert record is None


class TestFetchExperiments:
    """Tests for fetch_experiments."""

    @patch("sharkninja.haus._api.fetch_experiment_result")
    @patch("sharkninja.haus._api.list_experiment_ids")
    def test_one_record_per_experiment_with_nested_detail(
        self,
        mock_list: MagicMock,
        mock_fetch: MagicMock,
    ) -> None:
        """One record per experiment: metadata kept, detail nested in memory."""
        # The list endpoint returns OBJECTS (metadata), not bare ids.
        mock_list.return_value = [
            {"experiment_id": "1", "name": "a"},
            {"experiment_id": "2", "name": "b"},
        ]
        mock_fetch.side_effect = [
            {"experiment_id": "1", "kpis": []},
            {"experiment_id": "2", "kpis": []},
        ]

        records = _api.fetch_experiments("id", "secret", "org", MagicMock())

        # Each detail call received the extracted id, not the whole object.
        assert [c.args[2] for c in mock_fetch.call_args_list] == ["1", "2"]
        assert [r["experiment_id"] for r in records] == ["1", "2"]
        # Metadata is preserved as top-level fields...
        assert records[0]["name"] == "a"
        # ...the detail payload is nested under experiment_results...
        assert records[0][_constants.RESULTS_KEY] == {
            "experiment_id": "1",
            "kpis": [],
        }
        # ...and each record is stamped with a single run-level _retrieved_at.
        assert records[0][_constants.RETRIEVED_AT_KEY]
        assert (
            records[0][_constants.RETRIEVED_AT_KEY]
            == records[1][_constants.RETRIEVED_AT_KEY]
        )

    @patch("sharkninja.haus._api.fetch_experiment_result")
    @patch("sharkninja.haus._api.list_experiment_ids")
    def test_experiment_without_results_kept_with_null(
        self,
        mock_list: MagicMock,
        mock_fetch: MagicMock,
    ) -> None:
        """A 404 (None) experiment is still a record, with results == None."""
        mock_list.return_value = [
            {"experiment_id": "1"},
            {"experiment_id": "2"},
        ]
        mock_fetch.side_effect = [None, {"experiment_id": "2"}]

        records = _api.fetch_experiments("id", "secret", "org", MagicMock())

        assert [r["experiment_id"] for r in records] == ["1", "2"]
        assert records[0][_constants.RESULTS_KEY] is None
        assert records[1][_constants.RESULTS_KEY] == {"experiment_id": "2"}

    @patch("sharkninja.haus._api.fetch_experiment_result")
    @patch("sharkninja.haus._api.list_experiment_ids")
    def test_no_experiments_returns_empty_list(
        self,
        mock_list: MagicMock,
        mock_fetch: MagicMock,
    ) -> None:
        """No experiments yields an empty list and no detail calls."""
        mock_list.return_value = []

        assert not _api.fetch_experiments("id", "secret", "org", MagicMock())
        mock_fetch.assert_not_called()

    @patch(
        "sharkninja.haus._api.list_experiment_ids",
        side_effect=requests.exceptions.HTTPError("401 Unauthorized"),
    )
    def test_propagates_auth_error(self, _mock_list: MagicMock) -> None:
        """A failing list call (e.g. bad token) surfaces, not swallowed."""
        with pytest.raises(requests.exceptions.HTTPError):
            _api.fetch_experiments("id", "secret", "org", MagicMock())


class TestSendWithRetries:
    """Tests for send_with_retries beyond the status-code paths above."""

    @patch("sharkninja.haus._api.time.sleep")
    def test_retries_connection_error_then_succeeds(
        self, mock_sleep: MagicMock
    ) -> None:
        """The client retries a dropped connection or a timeout like a 5xx."""
        ok = MagicMock()
        ok.status_code = 200
        send = MagicMock(
            side_effect=[
                requests.ConnectionError("reset"),
                requests.Timeout(),
                ok,
            ]
        )

        response = _api.send_with_retries(
            send, "https://example.com", MagicMock()
        )

        assert response is ok
        assert send.call_count == 3
        assert mock_sleep.call_count == 2

    @patch("sharkninja.haus._api.time.sleep")
    def test_connection_error_on_every_attempt_raises(
        self, _mock_sleep: MagicMock
    ) -> None:
        """The client raises the error after its last attempt fails."""
        send = MagicMock(side_effect=requests.ConnectionError("reset"))

        with pytest.raises(requests.ConnectionError):
            _api.send_with_retries(send, "https://example.com", MagicMock())

        assert send.call_count == _api._MAX_RETRIES

    @patch("sharkninja.haus._api.time.sleep")
    def test_last_attempt_does_not_claim_a_retry(
        self, mock_sleep: MagicMock
    ) -> None:
        """The client logs retry exhaustion on the last 5xx and does not sleep."""
        failing = MagicMock()
        failing.status_code = 503
        failing.headers = {}
        logger = MagicMock()

        response = _api.send_with_retries(
            MagicMock(return_value=failing), "https://example.com", logger
        )

        assert response is failing
        assert mock_sleep.call_count == _api._MAX_RETRIES - 1
        assert logger.warning.call_args[0][0].startswith("Giving up")

    @patch("sharkninja.haus._api.time.sleep")
    def test_truncated_response_is_retried(
        self, mock_sleep: MagicMock
    ) -> None:
        """The client retries an incomplete response body like a dropped connection."""
        ok = MagicMock()
        ok.status_code = 200
        send = MagicMock(
            side_effect=[requests.exceptions.ChunkedEncodingError("cut"), ok]
        )

        response = _api.send_with_retries(
            send, "https://example.com", MagicMock()
        )

        assert response is ok
        mock_sleep.assert_called_once()

    def test_non_transient_error_is_not_retried(self) -> None:
        """A bad URL is a bug, so it raises at once instead of retrying."""
        send = MagicMock(side_effect=requests.exceptions.InvalidURL("bad"))

        with pytest.raises(requests.exceptions.InvalidURL):
            _api.send_with_retries(send, "https://example.com", MagicMock())

        assert send.call_count == 1

    @pytest.mark.parametrize(
        "retry_after, expected",
        [
            ("0", _api._MIN_RETRY_WAIT_SECONDS),
            ("3600", _api._MAX_RETRY_WAIT_SECONDS),
            ("7", 7),
            ("\u00b2", 1),  # a non-ASCII digit must not crash the parser
        ],
    )
    @patch("sharkninja.haus._api.time.sleep")
    def test_retry_after_is_bounded(
        self, mock_sleep: MagicMock, retry_after: str, expected: int
    ) -> None:
        """The client limits Retry-After to a minimum and a maximum wait."""
        limited = MagicMock()
        limited.status_code = 429
        limited.headers = {"Retry-After": retry_after}
        ok = MagicMock()
        ok.status_code = 200

        _api.send_with_retries(
            MagicMock(side_effect=[limited, ok]),
            "https://example.com",
            MagicMock(),
        )

        mock_sleep.assert_called_once_with(expected)

    @patch("sharkninja.haus._api.time.sleep")
    def test_http_date_retry_after_falls_back_to_backoff(
        self, mock_sleep: MagicMock
    ) -> None:
        """The client ignores an HTTP-date Retry-After and uses exponential backoff."""
        limited = MagicMock()
        limited.status_code = 429
        limited.headers = {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}
        ok = MagicMock()
        ok.status_code = 200

        _api.send_with_retries(
            MagicMock(side_effect=[limited, ok]),
            "https://example.com",
            MagicMock(),
        )

        mock_sleep.assert_called_once_with(1)
