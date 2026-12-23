"""Shared test fixtures for unit tests."""

from unittest import mock


def build_mock_snowflake_resource() -> (
    tuple[mock.MagicMock, mock.MagicMock, mock.MagicMock]
):
    """A mock Snowflake resource, connection, and cursor for pipeline tests.

    Returns ``(mock_resource, mock_conn, mock_cursor)`` wired so that
    ``mock_resource.get_connection()`` yields ``mock_conn`` and
    ``mock_conn.cursor()`` returns ``mock_cursor``.
    """
    mock_conn = mock.MagicMock()
    mock_cursor = mock.MagicMock()
    mock_conn.cursor.return_value = mock_cursor

    mock_resource = mock.MagicMock()
    mock_resource.get_connection.return_value.__enter__ = mock.Mock(
        return_value=mock_conn
    )
    mock_resource.get_connection.return_value.__exit__ = mock.Mock(
        return_value=False
    )
    return mock_resource, mock_conn, mock_cursor
