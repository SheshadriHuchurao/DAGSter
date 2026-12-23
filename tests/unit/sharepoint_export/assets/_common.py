"""Code shared across `tests.unit.sharepoint_export.assets`."""

from unittest import mock


def build_snowflake_resource(
    row: tuple[int, int] | None = None,
    description: list[tuple[str]] | None = None,
    rows: list[tuple[object, ...]] | None = None,
    batches: list[list[tuple[object, ...]]] | None = None,
) -> mock.Mock:
    """Builds a mock Snowflake resource."""
    snowflake = mock.MagicMock()
    connection = mock.MagicMock()
    cursor = mock.MagicMock()
    cursor.fetchone.return_value = row
    cursor.description = description or []
    cursor.fetchall.return_value = rows or []
    cursor.fetchmany.side_effect = [*(batches or []), []]
    connection.cursor.return_value = cursor
    snowflake.get_connection.return_value.__enter__.return_value = connection
    return snowflake
