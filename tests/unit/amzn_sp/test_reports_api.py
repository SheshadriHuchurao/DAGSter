"""This module contains unit tests for the module `_reports_api`."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

# In order for a fixture to be used, a parameter name must be the same as the
# name of the fixture.
# pylint: disable=redefined-outer-name

import gzip
import json
import logging
from typing import Any, cast
from unittest import mock

import pytest
import requests
import spapi
import urllib3

import dagster
from sharkninja.amzn_sp import _account_info, _reports_api, _sp_api
from sharkninja.common import timestamp_utils


@pytest.fixture
def mock_client_setup(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[_reports_api.Client, mock.Mock, dict[str, Any]]:
    """Create a client with mocked SP API dependencies."""
    account = _account_info.ACCOUNTS[0]
    monkeypatch.setenv(f"AMZN_SP_API_CLIENT_ID_{account.app_id}", "id")
    monkeypatch.setenv(
        f"AMZN_SP_API_CLIENT_SECRET_{account.app_id}",
        "secret",
    )
    monkeypatch.setenv(
        f"AMZN_SP_API_REFRESH_TOKEN_{account.refresh_token_id}", "token"
    )

    config_kwargs: dict[str, Any] = {}

    def fake_config(**kwargs: Any) -> mock.Mock:
        config_kwargs.update(kwargs)
        return mock.Mock()

    monkeypatch.setattr(_reports_api.spapi, "SPAPIConfig", fake_config)

    spapi_client = mock.Mock()
    spapi_client.api_client = mock.sentinel.api
    monkeypatch.setattr(
        _reports_api.spapi, "SPAPIClient", mock.Mock(return_value=spapi_client)
    )

    reports_api = mock.Mock()
    monkeypatch.setattr(
        _reports_api.spapi, "ReportsApi", mock.Mock(return_value=reports_api)
    )

    client = _reports_api.Client(logging.getLogger(__name__), account)
    return client, reports_api, config_kwargs


def test_create_daily_report(
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Tests the method `create_daily_report`."""
    client, reports_api, config_kwargs = mock_client_setup
    response = mock.Mock(report_id="a report id")
    reports_api.create_report.return_value = response

    report_id = client.create_daily_report(
        timestamp_utils.DateRange("2024-04-10", "2024-04-10"),
        _reports_api.ReportType.SALES,
        _sp_api.DistributorView.MANUFACTURING,
    )

    assert report_id == "a report id"
    reports_api.create_report.assert_called_once_with(
        {
            _reports_api.REPORT_OPTIONS: {
                _reports_api.DISTRIBUTOR_VIEW: _sp_api.DistributorView.MANUFACTURING,
                "sellingProgram": "RETAIL",
                "reportPeriod": "DAY",
            },
            "reportType": "GET_VENDOR_SALES_REPORT",
            "dataStartTime": "2024-04-10",
            "dataEndTime": "2024-04-10",
            "marketplaceIds": [client._account.marketplace.marketplace_id],
        }
    )
    assert config_kwargs["client_id"] == "id"
    assert config_kwargs["client_secret"] == "secret"
    assert config_kwargs["refresh_token"] == "token"
    assert config_kwargs["region"] == client._account.marketplace.region.name


def test_create_report_protocol_error_retries(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A test that a `ProtocolError` while creating a report is retried."""
    client, reports_api, _ = mock_client_setup
    response = mock.Mock(report_id="a report id")
    reports_api.create_report.side_effect = [
        urllib3.exceptions.ProtocolError("Connection broken"),
        response,
    ]
    monkeypatch.setattr(_reports_api.time, "sleep", lambda _x: None)

    with caplog.at_level(logging.INFO):
        report_id = client.create_daily_report(
            timestamp_utils.DateRange("2024-04-10", "2024-04-10"),
            _reports_api.ReportType.SALES,
            _sp_api.DistributorView.MANUFACTURING,
        )

    assert report_id == "a report id"
    assert reports_api.create_report.call_count == 2
    assert "Error creating report" in caplog.text


def test_create_report_protocol_error_limit(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """A test that too many `ProtocolError`s raise `RuntimeError`."""
    client, reports_api, _ = mock_client_setup
    reports_api.create_report.side_effect = [
        urllib3.exceptions.ProtocolError("Connection broken")
    ] * (client._RETRY_LIMIT + 2)
    monkeypatch.setattr(_reports_api.time, "sleep", lambda _x: None)

    with pytest.raises(RuntimeError):
        client.create_daily_report(
            timestamp_utils.DateRange("2024-04-10", "2024-04-10"),
            _reports_api.ReportType.SALES,
            _sp_api.DistributorView.MANUFACTURING,
        )


def test_get_report_document_id(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Tests the method `get_report_document_id`."""
    client, reports_api, _ = mock_client_setup
    response_1 = mock.Mock(
        processing_status=_sp_api.ProcessingStatus.IN_PROGRESS
    )
    response_2 = mock.Mock(
        processing_status=_sp_api.ProcessingStatus.DONE,
        report_document_id="a document id",
    )
    reports_api.get_report.side_effect = [response_1, response_2]
    monkeypatch.setattr(_reports_api.time, "sleep", lambda x: None)

    document_id = client.get_report_document_id("RID")

    assert document_id == "a document id"
    assert reports_api.get_report.call_count == 2


def test_get_report_document_id_api_exception(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Ensures API errors are retried."""
    client, reports_api, _ = mock_client_setup
    response = mock.Mock(
        processing_status=_sp_api.ProcessingStatus.DONE,
        report_document_id="doc",
    )
    reports_api.get_report.side_effect = [spapi.ApiException(), response]
    monkeypatch.setattr(_reports_api.time, "sleep", lambda _x: None)

    document_id = client.get_report_document_id("RID")

    assert document_id == "doc"
    assert reports_api.get_report.call_count == 2


def test_get_report_document_id_api_exception_limit(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Ensures too many API errors raise `RuntimeError`."""
    client, reports_api, _ = mock_client_setup
    reports_api.get_report.side_effect = [spapi.ApiException()] * (
        client._RETRY_LIMIT + 2
    )
    monkeypatch.setattr(_reports_api.time, "sleep", lambda _x: None)

    with pytest.raises(RuntimeError):
        client.get_report_document_id("RID")


def test_get_document_contents(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Tests the method `get_document_contents`."""
    client, reports_api, _ = mock_client_setup
    doc_resp = mock.Mock(
        url="http://example.com", compression_algorithm="GZIP"
    )
    reports_api.get_report_document.return_value = doc_resp

    data = json.dumps({"salesByAsin": [{"asin": "A1"}]}).encode()
    compressed = gzip.compress(data)

    side_effect = [
        requests.exceptions.ReadTimeout("Far away"),
        mock.Mock(content=compressed),
    ]
    monkeypatch.setattr(
        _reports_api.requests, "get", mock.Mock(side_effect=side_effect)
    )
    monkeypatch.setattr(_reports_api.time, "sleep", lambda _x: None)

    with caplog.at_level(logging.INFO):
        result = client.get_document_contents("DOC")

    assert result == {"salesByAsin": [{"asin": "A1"}]}
    # pylint: disable=no-member
    assert cast(mock.Mock, _reports_api.requests.get).call_count == 2
    # pylint: enable=no-member
    assert caplog.text.startswith("WARNING")
    assert caplog.text.endswith(
        "Error while trying to get the report document: Far away. \n"
    )


def test_create_hourly_report(
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Tests the method `create_hourly_report`."""
    client, reports_api, _ = mock_client_setup
    response = mock.Mock(report_id="hid")
    reports_api.create_report.return_value = response
    key = "2025-06-20-16:00"
    report_id = client.create_hourly_report(
        dagster.PartitionKeyRange(key, key),
        _reports_api.ReportType.SALES_HOURLY,
    )
    assert report_id == "hid"
    reports_api.create_report.assert_called_once_with(
        {
            "reportType": "GET_VENDOR_REAL_TIME_SALES_REPORT",
            "dataStartTime": "2025-06-20T16:00:00Z",
            "dataEndTime": "2025-06-20T17:00:00Z",
            "marketplaceIds": [client._account.marketplace.marketplace_id],
        }
    )


def test_get_document_contents_timeout_limit(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Ensures timeout retries raise `RuntimeError`."""
    client, reports_api, _ = mock_client_setup
    doc_resp = mock.Mock(
        url="http://example.com", compression_algorithm="GZIP"
    )
    reports_api.get_report_document.return_value = doc_resp
    side_effect = [requests.exceptions.ReadTimeout("oops")] * (
        client._RETRY_LIMIT + 2
    )
    monkeypatch.setattr(
        _reports_api.requests, "get", mock.Mock(side_effect=side_effect)
    )
    monkeypatch.setattr(_reports_api.time, "sleep", lambda _x: None)
    with pytest.raises(RuntimeError):
        client.get_document_contents("DOC")


def test_get_document_contents_connection_error(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A test that a `ConnectionError` while fetching the document is retried."""
    client, reports_api, _ = mock_client_setup
    doc_resp = mock.Mock(
        url="http://example.com", compression_algorithm="GZIP"
    )
    reports_api.get_report_document.return_value = doc_resp

    data = json.dumps({"salesByAsin": [{"asin": "A1"}]}).encode()
    compressed = gzip.compress(data)
    side_effect = [
        requests.exceptions.ConnectionError("Broken"),
        mock.Mock(content=compressed),
    ]
    monkeypatch.setattr(
        _reports_api.requests, "get", mock.Mock(side_effect=side_effect)
    )
    monkeypatch.setattr(_reports_api.time, "sleep", lambda _x: None)

    with caplog.at_level(logging.INFO):
        result = client.get_document_contents("DOC")

    assert result == {"salesByAsin": [{"asin": "A1"}]}
    # pylint: disable=no-member
    assert cast(mock.Mock, _reports_api.requests.get).call_count == 2
    # pylint: enable=no-member
    assert "Error while trying to get the report document: Broken" in (
        caplog.text
    )


def test_get_document_contents_bad_gzip(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Ensures `DocumentRetrievalError` is raised when gzip fails."""
    client, reports_api, _ = mock_client_setup
    doc_resp = mock.Mock(
        url="http://example.com", compression_algorithm="GZIP"
    )
    reports_api.get_report_document.return_value = doc_resp
    response = mock.Mock(content=b"bad", status_code=200, reason="OK")
    monkeypatch.setattr(
        _reports_api.requests, "get", mock.Mock(return_value=response)
    )
    monkeypatch.setattr(
        _reports_api.gzip,
        "decompress",
        mock.Mock(side_effect=gzip.BadGzipFile("bad")),
    )
    with pytest.raises(_sp_api.DocumentRetrievalError):
        client.get_document_contents("DOC")


def test_get_document_contents_json_decode_error(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """A test that a decode failure raises `DocumentRetrievalError`."""
    client, reports_api, _ = mock_client_setup
    doc_resp = mock.Mock(
        url="http://example.com", compression_algorithm="GZIP"
    )
    reports_api.get_report_document.return_value = doc_resp
    monkeypatch.setattr(
        _reports_api.requests,
        "get",
        mock.Mock(return_value=mock.Mock(content=b"content")),
    )
    monkeypatch.setattr(
        _reports_api.gzip,
        "decompress",
        mock.Mock(return_value=b"not json"),
    )
    with pytest.raises(
        _sp_api.DocumentRetrievalError, match="Failed to decode"
    ):
        client.get_document_contents("DOC")


def test_get_document_contents_api_exception_retries(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Ensures retries happen when `get_report_document` raises `ApiException`."""
    client, reports_api, _ = mock_client_setup
    doc_resp = mock.Mock(
        url="http://example.com", compression_algorithm="GZIP"
    )
    reports_api.get_report_document.side_effect = [
        _reports_api.spapi.ApiException("fail"),
        doc_resp,
    ]
    data = json.dumps({"a": 1}).encode()
    compressed = gzip.compress(data)
    monkeypatch.setattr(
        _reports_api.requests,
        "get",
        mock.Mock(return_value=mock.Mock(content=compressed)),
    )
    monkeypatch.setattr(_reports_api.time, "sleep", lambda _x: None)
    with caplog.at_level(logging.INFO):
        result = client.get_document_contents("DOC")
    assert result == {"a": 1}
    assert reports_api.get_report_document.call_count == 2
    assert "Error retrieving report document DOC" in caplog.text


def test_get_document_contents_api_exception_limit(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Ensures exceeding retries raises `RuntimeError`."""
    client, reports_api, _ = mock_client_setup
    reports_api.get_report_document.side_effect = [
        _reports_api.spapi.ApiException("fail")
    ] * (client._RETRY_LIMIT + 2)
    monkeypatch.setattr(_reports_api.time, "sleep", lambda _x: None)
    with pytest.raises(RuntimeError):
        client.get_document_contents("DOC")


def test_get_document_contents_bad_compression(
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Ensures a bad compression algorithm triggers an error."""
    client, reports_api, _ = mock_client_setup
    doc_resp = mock.Mock(url="http://example.com", compression_algorithm="ZIP")
    reports_api.get_report_document.return_value = doc_resp
    with pytest.raises(ValueError):
        client.get_document_contents("DOC")


def test_get_document_contents_missing_url(
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Ensures a missing URL raises `ValueError` before retrieval."""
    client, reports_api, _ = mock_client_setup
    doc_resp = mock.Mock(url=None, compression_algorithm="GZIP")
    reports_api.get_report_document.return_value = doc_resp

    with pytest.raises(ValueError, match="missing a URL"):
        client.get_document_contents("DOC")


def test_get_document_contents_not_yet_available(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Ensures not-yet-available responses raise `NotYetAvailableError`."""
    client, reports_api, _ = mock_client_setup
    doc_resp = mock.Mock(
        url="http://example.com", compression_algorithm="GZIP"
    )
    reports_api.get_report_document.return_value = doc_resp

    data = gzip.compress(
        json.dumps(
            {
                "errorDetails": {
                    "message": "report data for the requested date range is not yet available",
                }
            }
        ).encode()
    )
    monkeypatch.setattr(
        _reports_api.requests,
        "get",
        mock.Mock(return_value=mock.Mock(content=data)),
    )

    with pytest.raises(_sp_api.NotYetAvailableError):
        client.get_document_contents("DOC")


def test_get_document_contents_error_details(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[_reports_api.Client, mock.Mock, dict[str, Any]],
) -> None:
    """Ensures other error details raise `DocumentRetrievalError`."""
    client, reports_api, _ = mock_client_setup
    doc_resp = mock.Mock(
        url="http://example.com", compression_algorithm="GZIP"
    )
    reports_api.get_report_document.return_value = doc_resp

    data = gzip.compress(
        json.dumps({"errorDetails": {"message": "other error"}}).encode()
    )
    monkeypatch.setattr(
        _reports_api.requests,
        "get",
        mock.Mock(return_value=mock.Mock(content=data)),
    )

    with pytest.raises(_sp_api.DocumentRetrievalError):
        client.get_document_contents("DOC")
