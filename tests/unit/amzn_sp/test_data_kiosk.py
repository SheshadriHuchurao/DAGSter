"""This module contains unit tests for the module `_data_kiosk`."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

# In order for a fixture to be used, a parameter name must be the same as the
# name of the fixture.
# pylint: disable=redefined-outer-name

import logging
from typing import Any
from unittest import mock

import pytest
import requests
import spapi

from sharkninja.amzn_sp import _account_info, _data_kiosk, _sp_api
from sharkninja.common import timestamp_utils


@pytest.fixture
def mock_client_setup(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[_data_kiosk.Client, mock.Mock, _account_info.Account]:
    """Create a client with mocked SP API dependencies."""
    account = _account_info.ACCOUNTS[0]
    queries_api = mock.Mock()
    sp_api_client = mock.Mock()
    sp_api_client.api_client = mock.sentinel.api_client
    monkeypatch.setattr(
        _data_kiosk._sp_api,
        "make_client",
        mock.Mock(return_value=sp_api_client),
    )
    monkeypatch.setattr(
        _data_kiosk.spapi,
        "QueriesApi",
        mock.Mock(return_value=queries_api),
    )
    client = _data_kiosk.Client(logging.getLogger(__name__), account)
    return client, queries_api, account


def test_create_query(
    mock_client_setup: tuple[
        _data_kiosk.Client, mock.Mock, _account_info.Account
    ],
) -> None:
    """Tests the method `create_query`."""
    client, queries_api, account = mock_client_setup
    queries_api.create_query.return_value = mock.Mock(query_id="query-id")

    query_id = client.create_query(
        timestamp_utils.DateRange("2024-01-02", "2024-01-03"),
        _sp_api.DistributorView.MANUFACTURING,
    )

    assert query_id == "query-id"
    body = queries_api.create_query.call_args.kwargs["body"]
    query = body["query"]
    assert "manufacturingView" in query
    assert "2024-01-02" in query
    assert "2024-01-03" in query
    assert account.marketplace.currency_code in query


def test_get_document_id_done(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[
        _data_kiosk.Client, mock.Mock, _account_info.Account
    ],
) -> None:
    """Tests the method `get_document_id` for successful queries."""
    client, queries_api, _ = mock_client_setup
    responses = [
        mock.Mock(processing_status=_sp_api.ProcessingStatus.IN_PROGRESS),
        mock.Mock(
            processing_status=_sp_api.ProcessingStatus.DONE,
            data_document_id="doc-id",
        ),
    ]
    queries_api.get_query.side_effect = responses
    monkeypatch.setattr(_data_kiosk.time, "sleep", lambda _x: None)

    document_id = client.get_document_id("query-id")

    assert document_id == "doc-id"
    assert queries_api.get_query.call_count == 2


def test_get_document_id_fatal(
    mock_client_setup: tuple[
        _data_kiosk.Client, mock.Mock, _account_info.Account
    ],
) -> None:
    """Tests the method `get_document_id` for fatal queries."""
    client, queries_api, _ = mock_client_setup
    queries_api.get_query.return_value = mock.Mock(
        processing_status=_sp_api.ProcessingStatus.FATAL,
        error_document_id="error-id",
    )

    document_id = client.get_document_id("query-id")

    assert document_id == "error-id"


def test_get_document_id_api_exception_limit(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[
        _data_kiosk.Client, mock.Mock, _account_info.Account
    ],
) -> None:
    """Ensures too many API errors raise `RuntimeError`."""
    client, queries_api, _ = mock_client_setup
    queries_api.get_query.side_effect = [spapi.ApiException()] * (
        client._RETRY_LIMIT + 2
    )
    monkeypatch.setattr(_data_kiosk.time, "sleep", lambda _x: None)

    with pytest.raises(RuntimeError):
        client.get_document_id("query-id")


def test_get_document_contents_retries_and_decodes(
    monkeypatch: pytest.MonkeyPatch,
    mock_client_setup: tuple[
        _data_kiosk.Client, mock.Mock, _account_info.Account
    ],
) -> None:
    """Ensures documents are retrieved with retries and decoded."""
    client, queries_api, _ = mock_client_setup
    queries_api.get_document.side_effect = [
        spapi.ApiException(),
        mock.Mock(document_url="http://example.com"),
    ]
    monkeypatch.setattr(_data_kiosk.time, "sleep", lambda _x: None)

    get_responses: list[Any] = [
        requests.RequestException("timeout"),
        mock.Mock(content=b"  payload  "),
    ]
    monkeypatch.setattr(
        _data_kiosk.requests,
        "get",
        mock.Mock(side_effect=get_responses),
    )

    document_contents = client.get_document_contents("doc-id")

    assert document_contents == "payload"
    assert queries_api.get_document.call_count == 2
    assert isinstance(_data_kiosk.requests.get, mock.Mock)
    # The function `requests.get` mocked a few lines above, so `requests.get`
    # does have the attribute `call_count`.
    # pylint: disable=no-member
    assert _data_kiosk.requests.get.call_count == 2
    # pylint: enable=no-member


def test_get_document_contents_missing_url(
    mock_client_setup: tuple[
        _data_kiosk.Client, mock.Mock, _account_info.Account
    ],
) -> None:
    """Ensures missing document URLs raise an error."""
    client, queries_api, _ = mock_client_setup
    queries_api.get_document.return_value = mock.Mock(document_url=None)

    with pytest.raises(ValueError):
        client.get_document_contents("doc-id")


def test_get_document_contents_not_yet_available(
    mock_client_setup: tuple[
        _data_kiosk.Client, mock.Mock, _account_info.Account
    ],
) -> None:
    """Ensures "not yet available" responses raise the custom error."""
    client, queries_api, _ = mock_client_setup
    queries_api.get_document.return_value = mock.Mock(
        document_url="http://example.com"
    )
    response = mock.Mock(content=b"not yet available")

    with mock.patch.object(_data_kiosk.requests, "get", return_value=response):
        with pytest.raises(_sp_api.NotYetAvailableError):
            client.get_document_contents("doc-id")
