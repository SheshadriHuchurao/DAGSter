"""This module contains unit tests for the module `_startrack_portal`."""

from collections.abc import Iterator
from typing import Final
from unittest import mock

import pytest

import dagster
from sharkninja.gfk import _startrack_portal

_API_KEY: Final = "test-key"


@pytest.fixture
def mock_session() -> Iterator[mock.MagicMock]:
    """Fixture that mocks the requests.Session class."""
    with mock.patch(
        "sharkninja.gfk._startrack_portal.requests.Session",
        autospec=True,
    ) as mock_sess:
        mock_sess.return_value.headers = mock.MagicMock()
        yield mock_sess


# pylint: disable=protected-access

# pylint: disable=redefined-outer-name


def test_setup_for_execution(mock_session: mock.MagicMock) -> None:
    """Tests the method `setup_for_execution`."""
    mock_sess_instance = mock_session.return_value
    context = dagster.build_init_resource_context()
    resource = _startrack_portal.Resource(api_key=_API_KEY)
    resource.setup_for_execution(context)
    expected_headers = {
        "x-api-key": _API_KEY,
        "Accept-Language": "en",
        "accept": "text/plain",
    }
    mock_sess_instance.headers.update.assert_called_once_with(expected_headers)
    assert resource._logger is context.log
    assert resource._session is mock_sess_instance


def test_get(mock_session: mock.MagicMock) -> None:
    """Tests the method `get`."""
    mock_sess_instance = mock_session.return_value

    # ⭐ FIX: Provide a stub logger with debug() method
    context = mock.MagicMock()
    context.log = mock.MagicMock()
    context.log.debug = mock.MagicMock()
    context.log.info = mock.MagicMock()
    context.log.warning = mock.MagicMock()
    context.log.error = mock.MagicMock()

    resource = _startrack_portal.Resource(api_key=_API_KEY)
    resource.setup_for_execution(context)

    mock_response = mock.Mock()
    mock_sess_instance.get.return_value = mock_response

    url_end = "/foo"
    result = resource.get(url_end, params={"a": 1})

    expected_url = "https://startrack.mi.gfk.com/api/v1/Reports/foo"

    context.log.debug.assert_any_call(f"Fetching {expected_url}")
    mock_sess_instance.get.assert_called_once_with(
        expected_url, timeout=_startrack_portal._TIME_LIMIT, params={"a": 1}
    )
    context.log.debug.assert_any_call(
        f"Response status code: {mock_response.status_code}"
    )

    assert result is mock_response


@pytest.mark.parametrize(
    "content_disposition",
    [
        "attachment; filename=GB_MTH_Sep26.csv; "
        "filename*=UTF-8''GB_MTH_Sep26.csv",
        'attachment; filename="GB_MTH_Sep26.csv"',
        "attachment; filename*=UTF-8''GB_MTH_Sep26.csv",
        "attachment; filename*=UTF-8''GB%5FMTH%5FSep26.csv",
    ],
)
def test_extract_file_name(content_disposition: str) -> None:
    """Tests that `extract_file_name` reads the Content-Disposition name."""
    response = mock.Mock(headers={"Content-Disposition": content_disposition})
    assert _startrack_portal.extract_file_name(response) == "GB_MTH_Sep26.csv"


@pytest.mark.parametrize(
    "headers", [{}, {"Content-Disposition": "attachment"}]
)
def test_extract_file_name_without_file_name(headers: dict[str, str]) -> None:
    """Tests that `extract_file_name` returns None when no file name exists."""
    response = mock.Mock(headers=headers)
    assert _startrack_portal.extract_file_name(response) is None
