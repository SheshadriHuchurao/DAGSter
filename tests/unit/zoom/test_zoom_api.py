"""In this module are tests for the module `_zoom_api`."""

import datetime
import string
from typing import Final
from unittest import mock

import aiohttp
import pytest
import requests

import dagster
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


_HOURS_PER_DAY: Final = 24


def test_resource() -> None:
    """Tests the class `Resource`."""
    resource = _zoom_api.Resource(
        account_id="an account ID",
        client_id="a client ID",
        client_secret="a client secret",
    )
    init_resource_context = dagster.build_init_resource_context()
    with mock.patch("requests.post") as mock_post:
        mock_post.return_value.ok = True
        mock_post.return_value.json.return_value = {"access_token": "a token"}
        resource.setup_for_execution(init_resource_context)
    mock_post.assert_called_once()
    assert mock_post.call_args[0][0] == "https://zoom.us/oauth/token"
    assert mock_post.call_args[1] == {
        "params": {
            "grant_type": "account_credentials",
            "account_id": "an account ID",
        },
        "headers": {
            "Host": "zoom.us",
            "Authorization": "Basic YSBjbGllbnQgSUQ6YSBjbGllbnQgc2VjcmV0",
        },
        "timeout": 300,
    }
    assert set(resource.headers.keys()) == {"Authorization", "Accept"}
    assert resource.logger == init_resource_context.log


def test_time_range() -> None:
    """Tests the class `TimeRange`."""
    easter = _zoom_api.TimeRange.for_day("2025-04-20")
    assert easter.start == datetime.datetime(
        2025, 4, 20, tzinfo=datetime.timezone.utc
    )
    assert easter.end == datetime.datetime(
        2025, 4, 21, tzinfo=datetime.timezone.utc
    )


def test_resource_rejects_a_rejected_token_request() -> None:
    """Tests `Resource` when Zoom refuses to issue a token.

    The configuration jobs share one cron, so several token requests are
    in flight at once. A throttled one must name Zoom rather than
    surface as a missing dictionary key.
    """
    resource = _zoom_api.Resource(
        account_id="an account ID",
        client_id="a client ID",
        client_secret="a client secret",
    )
    context = dagster.build_init_resource_context()
    with mock.patch("requests.post") as mock_post:
        mock_post.return_value.ok = False
        mock_post.return_value.status_code = 429
        mock_post.return_value.text = "too many requests"
        with pytest.raises(requests.HTTPError, match="returned 429"):
            resource.setup_for_execution(context)


def test_resource_rejects_a_response_without_a_token() -> None:
    """Tests `Resource` when Zoom answers without a token."""
    resource = _zoom_api.Resource(
        account_id="an account ID",
        client_id="a client ID",
        client_secret="a client secret",
    )
    context = dagster.build_init_resource_context()
    with mock.patch("requests.post") as mock_post:
        mock_post.return_value.ok = True
        mock_post.return_value.json.return_value = {"reason": "nope"}
        with pytest.raises(requests.HTTPError, match="no access token"):
            resource.setup_for_execution(context)


def test_get_result_set() -> None:
    """Tests the method `get_result_set`."""
    resource = mock.MagicMock()
    with mock.patch("requests.Session") as mock_session:
        client = _zoom_api.SerialClient(resource)
        mock_session.return_value.headers.update.assert_called_once_with(
            resource.headers
        )
        mock_get = mock_session.return_value.get
        an_array_key = "a_key"
        mock_records = [{"field": "value"}]
        mock_json_response = {
            "total_records": 1,
            _zoom_api.SerialClient._NEXT_PAGE_TOKEN: "",
            an_array_key: mock_records,
        }
        mock_get.return_value.json.return_value = mock_json_response
        request = _zoom_api.ResultSetRequest(
            endpoint="someplace",
            array_key=an_array_key,
            time_range=_zoom_api.TimeRange.for_day("2024-10-24"),
        )
        result_set = client.get_result_set(request)
        assert result_set == mock_records


def test_get_result_set_retry(
    capsys: pytest.CaptureFixture,
) -> None:
    """Tests that the method `get_result_set` retries and then raises ...

    when the response from the API is not ok.

    The mocked response's `raise_for_status` does not raise, so this also
    covers the fallback: were the loop to rely on that call to end, a
    permanently failing endpoint would retry forever.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint="data source",
        array_key="an array key",
        time_range=_zoom_api.TimeRange.for_day("2025-02-14"),
    )
    resource = mock.MagicMock()
    init_resource_context = dagster.build_init_resource_context()
    resource.logger = init_resource_context.log
    with mock.patch("requests.Session") as mock_session, mock.patch(
        "time.sleep"
    ) as mock_sleep:
        client = _zoom_api.SerialClient(resource)
        mock_get = mock_session.return_value.get
        mock_response = mock_get.return_value
        mock_response.ok = False
        mock_response.status_code = 401
        mock_response.text = "The Zoom API being the Zoom API"
        mock_response.json.return_value = {}
        mock_json_response = mock_response.json.return_value
        mock_json_response[client._NEXT_PAGE_TOKEN] = None
        with pytest.raises(requests.HTTPError, match="returned 401"):
            client.get_result_set(request)
    mock_sleep.assert_has_calls((mock.call(30), mock.call(30)))
    assert mock_get.call_count == client._MAX_RETRIES + 1
    captured = capsys.readouterr()
    lines = captured.err.split("\n")
    assert lines[0].endswith("WARNING - system - API response not ok")
    assert lines[1].endswith(
        "WARNING - system - The Zoom API being the Zoom API"
    )
    assert lines[2].endswith("INFO - system - Waiting and then retrying")
    assert lines[8].endswith("ERROR - system - Max retries reached")


def test_get_result_set_raises_this_module_s_error(
    capsys: pytest.CaptureFixture,
) -> None:
    """Tests the error raised when `raise_for_status` raises too.

    A real response with a status `requests` classifies as an error
    makes `raise_for_status` raise first. Its message names the URL
    rather than the endpoint, so this module raises its own error and
    keeps that one as the cause.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/queues",
        array_key="queues",
    )
    resource = mock.MagicMock()
    init_resource_context = dagster.build_init_resource_context()
    resource.logger = init_resource_context.log
    from_requests = requests.HTTPError("401 Client Error: for url: ...")
    with mock.patch("requests.Session") as mock_session, mock.patch(
        "time.sleep"
    ):
        client = _zoom_api.SerialClient(resource)
        mock_response = mock_session.return_value.get.return_value
        mock_response.ok = False
        mock_response.status_code = 401
        mock_response.text = "no scope"
        mock_response.raise_for_status.side_effect = from_requests
        with pytest.raises(requests.HTTPError) as caught:
            client.get_result_set(request)
    assert str(caught.value) == (
        "The Zoom API returned 401 for /contact_center/queues."
    )
    assert caught.value.__cause__ is from_requests
    capsys.readouterr()


def test_get_result_set_allegedly_10000() -> None:
    """Tests the method `get_result_set` with allegedly 10,000 records."""
    resource = mock.MagicMock()
    with mock.patch("requests.Session") as mock_session:
        client = _zoom_api.SerialClient(resource)
        mock_get = mock_session.return_value.get
        an_array_key = "a_key"
        mock_records = [{"field": "value"}]
        mock_json_response = {
            "total_records": 10_000,
            _zoom_api.SerialClient._NEXT_PAGE_TOKEN: "",
            an_array_key: mock_records,
        }
        mock_get.return_value.json.return_value = mock_json_response
        request = _zoom_api.ResultSetRequest(
            endpoint="someplace",
            array_key=an_array_key,
            time_range=_zoom_api.TimeRange.for_day("2024-12-05"),
        )
        with pytest.raises(
            RuntimeError,
            match="The result set allegedly contains 10,000 records.",
        ):
            client.get_result_set(request)


def test_get_result_set_10200() -> None:
    """Tests the method `get_result_set` with 10,200 records."""
    resource = mock.MagicMock()
    with mock.patch("requests.Session") as mock_session:
        client = _zoom_api.SerialClient(resource)
        mock_get = mock_session.return_value.get
        an_array_key = "z_key"
        mock_records = [{"field": "value"} for _ in range(10_200)]
        mock_json_response = {
            "total_records": 10_201,
            _zoom_api.SerialClient._NEXT_PAGE_TOKEN: "",
            an_array_key: mock_records,
        }
        mock_get.return_value.json.return_value = mock_json_response
        request = _zoom_api.ResultSetRequest(
            endpoint="a_buggy_one",
            array_key=an_array_key,
            time_range=_zoom_api.TimeRange.for_day("2025-02-05"),
        )
        with pytest.raises(
            RuntimeError,
            match="The result set contains 10,200 records.",
        ):
            client.get_result_set(request)


def test_combine_smaller_result_sets() -> None:
    """Tests the method `combine_smaller_result_sets`."""
    an_array_key: Final = "customers"
    field_name: Final = "count"
    request = _zoom_api.ResultSetRequest(
        endpoint="satisfied",
        array_key=an_array_key,
        time_range=_zoom_api.TimeRange.for_day("2025-04-23"),
    )
    resource = mock.MagicMock()
    with mock.patch("requests.Session") as mock_session:
        mock_get = mock_session.return_value.get
        mock_get.return_value.json.side_effect = [
            {
                "total_records": 1,
                _zoom_api.SerialClient._NEXT_PAGE_TOKEN: "",
                an_array_key: [{field_name: num}],
            }
            for num in range(_HOURS_PER_DAY)
        ]
        client = _zoom_api.SerialClient(resource)
        combined = client.combine_smaller_result_sets(request)
    assert mock_get.call_count == _HOURS_PER_DAY
    assert len(combined) == _HOURS_PER_DAY
    assert combined[0][field_name] == 0
    assert combined[-1][field_name] == _HOURS_PER_DAY - 1


def test_get_specific_entity_info() -> None:
    """Tests the method `get_specific_entity_info`."""
    resource = mock.MagicMock()
    template = string.Template("/some/path/${identifier}")
    client = _zoom_api.ParallelClient(
        resource, template, _common.ENGAGEMENT_ID
    )
    engagement_id = "robin"
    engagement_ids = [engagement_id]
    with mock.patch("aiohttp.ClientSession") as mock_client_session:
        session = mock_client_session.return_value.__aenter__.return_value
        session.get = mock.MagicMock()
        response = session.get.return_value.__aenter__.return_value
        response.json.return_value = {"shiny": "object"}
        response.status = 200
        responses = client.get_specific_entity_info(engagement_ids)
        assert responses == [
            {
                **response.json.return_value,
                _common.ENGAGEMENT_ID: engagement_id,
            },
        ]


def test_get_specific_entity_info_transcript_text_vtt() -> None:
    """Tests handling transcript responses with text/vtt content type."""
    resource = mock.MagicMock()
    template = string.Template("/some/path/${identifier}")
    client = _zoom_api.ParallelClient(
        resource, template, _common.ENGAGEMENT_ID
    )
    engagement_id = "phoenix"
    engagement_ids = [engagement_id]
    transcript = "WEBVTT\n\n00:00.000 --> 00:01.000\nhello"
    with mock.patch("aiohttp.ClientSession") as mock_client_session:
        session = mock_client_session.return_value.__aenter__.return_value
        session.get = mock.MagicMock()
        response = session.get.return_value.__aenter__.return_value
        response.content_type = "text/vtt"
        response.text = mock.AsyncMock(return_value=transcript)
        response.json.return_value = {"ignored": "json"}
        response.status = 200
        responses = client.get_specific_entity_info(engagement_ids)
    assert responses == [
        {
            _zoom_api.TRANSCRIPT: transcript,
            _common.ENGAGEMENT_ID: engagement_id,
        }
    ]
    response.text.assert_awaited_once()
    response.json.assert_not_called()


def test_assemble_query_arguments_without_time_parameter_prefix() -> None:
    """Assemble query arguments without a time-parameter prefix."""
    request = _zoom_api.ResultSetRequest(
        endpoint="/some/endpoint",
        array_key="records",
        time_range=_zoom_api.TimeRange.for_day("2025-06-15"),
    )
    result = _zoom_api._assemble_query_arguments(request)
    assert result == {
        "page_size": 100,
        "from": "2025-06-15T00:00:00Z",
        "to": "2025-06-16T00:00:00Z",
    }


def test_assemble_query_arguments_with_end_time_prefix() -> None:
    """Assemble query arguments with the prefix "end_time_"."""
    request = _zoom_api.ResultSetRequest(
        endpoint="/some/endpoint",
        array_key="logs",
        time_range=_zoom_api.TimeRange.for_day("2026-04-05"),
        time_parameter_prefix=_common.END_TIME,
    )
    result = _zoom_api._assemble_query_arguments(request)
    assert result == {
        "page_size": 100,
        "end_time_from": "2026-04-05T00:00:00Z",
        "end_time_to": "2026-04-06T00:00:00Z",
    }


def test_get_specific_entity_info_retries_on_aiohttp_exception() -> None:
    """Tests that `get_specific_entity_info` retries on a `ClientPayloadError`."""
    resource = mock.MagicMock()
    template = string.Template("/some/path/${identifier}")
    client = _zoom_api.ParallelClient(resource, template)
    ids = ["entity_1"]
    successful_response = {"data": "ok"}
    with mock.patch("time.sleep") as mock_sleep, mock.patch(
        "random.randint"
    ) as mock_rand:
        client._collect_responses = mock.AsyncMock(  # type: ignore
            side_effect=[
                aiohttp.ClientPayloadError("Connection lost"),
                [successful_response],
            ]
        )
        mock_rand.return_value = 30
        results = client.get_specific_entity_info(ids)
    assert results == [successful_response]
    mock_sleep.assert_any_call(30)
    mock_rand.assert_called_once_with(80, 120)
    resource.logger.debug.assert_any_call("Batch failed")


def test_get_specific_entity_info_too_many() -> None:
    """Tests the method `get_specific_entity_info` with too many requests."""
    resource = mock.MagicMock()
    template = string.Template("/some/other/path/${identifier}")
    client = _zoom_api.ParallelClient(resource, template)
    engagement_id = "mark"
    engagement_ids = [engagement_id]
    with mock.patch(
        "aiohttp.ClientSession"
    ) as mock_client_session, mock.patch("random.randint") as mock_rand:
        session = mock_client_session.return_value.__aenter__.return_value
        session.get = mock.MagicMock()
        response = session.get.return_value.__aenter__.return_value
        response.json.return_value = {"worth": "getting", _zoom_api.CODE: 4001}
        response.status = 400
        mock_rand.return_value = 0
        with pytest.raises(
            _zoom_api.TryAgainError, match="Response code: 4001"
        ):
            client.get_specific_entity_info(engagement_ids)


def test_get_specific_entity_info_server_error() -> None:
    """Tests that server errors raise `TryAgainError`."""
    resource = mock.MagicMock()
    template = string.Template("/some/path/${identifier}")
    client = _zoom_api.ParallelClient(resource, template)
    engagement_id = "mark"
    engagement_ids = [engagement_id]
    with mock.patch(
        "aiohttp.ClientSession"
    ) as mock_client_session, mock.patch("random.randint") as mock_rand:
        session = mock_client_session.return_value.__aenter__.return_value
        session.get = mock.MagicMock()
        response = session.get.return_value.__aenter__.return_value
        response.status = 502
        response.json.return_value = {
            "title": "Error 502: Bad gateway",
            "status": 502,
            "retryable": True,
            "retry_after": 60,
            "what_you_should_do": "**Wait and retry.** "
            "Back off for at least 60 seconds. "
            "If the error persists, "
            "the website operator should check their origin server "
            "health and configuration.",
            "footer": "This error was generated by Cloudflare on behalf of the website owner.",
        }
        mock_rand.return_value = 0
        with pytest.raises(
            _zoom_api.TryAgainError, match="Response status: 502"
        ):
            client.get_specific_entity_info(engagement_ids)
