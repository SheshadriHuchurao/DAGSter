"""Unit tests for sharkninja.trackit._api."""

import json
from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.trackit import _api, _constants


def _response(status_code: int, content: bytes) -> MagicMock:
    """Builds a mock ``requests.Response`` with the given status and body."""
    response = MagicMock()
    response.status_code = status_code
    response.content = content
    if status_code >= 400:
        response.raise_for_status.side_effect = requests.HTTPError(
            str(status_code)
        )
    else:
        response.raise_for_status.return_value = None
    return response


class TestFetchAllActiveShipments:
    """Tests for fetch_all_active_shipments."""

    @patch("sharkninja.trackit._api.requests.get")
    def test_returns_bytes_and_count(self, mock_get: MagicMock) -> None:
        """Returns the raw payload bytes and the record count."""
        payload = [{"shipmentNum": "A1"}, {"shipmentNum": "B2"}]
        raw = json.dumps(payload).encode("utf-8")
        mock_get.return_value = _response(200, raw)

        result_raw, count = _api.fetch_all_active_shipments("key", MagicMock())

        assert result_raw == raw
        assert count == 2
        headers = mock_get.call_args[1]["headers"]
        assert headers[_constants.API_KEY_HEADER] == "key"

    @patch("sharkninja.trackit._api.requests.get")
    def test_empty_array_returns_zero(self, mock_get: MagicMock) -> None:
        """An empty shipment list is valid and yields a zero count."""
        mock_get.return_value = _response(200, b"[]")
        raw, count = _api.fetch_all_active_shipments("key", MagicMock())
        assert (raw, count) == (b"[]", 0)

    @patch("sharkninja.trackit._api.time.sleep")
    @patch("sharkninja.trackit._api.requests.get")
    def test_retries_on_retryable_status(
        self, mock_get: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """Retries a retryable status code and then succeeds."""
        mock_get.side_effect = [
            _response(503, b""),
            _response(200, b'[{"shipmentNum": "A1"}]'),
        ]
        _raw, count = _api.fetch_all_active_shipments("key", MagicMock())
        assert count == 1
        assert mock_get.call_count == 2
        mock_sleep.assert_called_once()

    @patch("sharkninja.trackit._api.time.sleep")
    @patch("sharkninja.trackit._api.requests.get")
    def test_raises_after_exhausting_retries(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Raises once every attempt returns a retryable status."""
        mock_get.return_value = _response(500, b"")
        with pytest.raises(requests.HTTPError):
            _api.fetch_all_active_shipments("key", MagicMock())
        assert mock_get.call_count == _constants.MAX_ATTEMPTS

    @patch("sharkninja.trackit._api.time.sleep")
    @patch("sharkninja.trackit._api.requests.get")
    def test_retries_on_request_exception(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Retries a connection error and then succeeds."""
        mock_get.side_effect = [
            requests.ConnectionError("boom"),
            _response(200, b"[]"),
        ]
        _raw, count = _api.fetch_all_active_shipments("key", MagicMock())
        assert count == 0
        assert mock_get.call_count == 2

    @patch("sharkninja.trackit._api.requests.get")
    def test_raises_on_non_retryable_status(self, mock_get: MagicMock) -> None:
        """Raises immediately on a non-retryable HTTP error (e.g. 401)."""
        mock_get.return_value = _response(401, b"")
        with pytest.raises(requests.HTTPError):
            _api.fetch_all_active_shipments("key", MagicMock())
        assert mock_get.call_count == 1

    @patch("sharkninja.trackit._api.requests.get")
    def test_raises_on_non_array_payload(self, mock_get: MagicMock) -> None:
        """Raises ValueError when the payload is a JSON object, not an array."""
        mock_get.return_value = _response(200, b'{"error": "nope"}')
        with pytest.raises(ValueError, match="not a JSON array"):
            _api.fetch_all_active_shipments("key", MagicMock())

    @patch("sharkninja.trackit._api.requests.get")
    def test_raises_on_non_object_elements(self, mock_get: MagicMock) -> None:
        """Raises ValueError when array elements are not JSON objects."""
        mock_get.return_value = _response(200, b'[{"a": 1}, "nope"]')
        with pytest.raises(ValueError, match="non-object element"):
            _api.fetch_all_active_shipments("key", MagicMock())

    @patch("sharkninja.trackit._api.requests.get")
    def test_raises_on_malformed_json(self, mock_get: MagicMock) -> None:
        """Raises ValueError when the payload is not valid JSON."""
        mock_get.return_value = _response(200, b"{not json")
        with pytest.raises(ValueError, match="not valid JSON"):
            _api.fetch_all_active_shipments("key", MagicMock())
