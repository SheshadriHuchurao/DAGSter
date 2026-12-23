"""Unit tests for shared LightSource utility helpers."""

from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import requests

from sharkninja.apac_supply_chain.resources import lightsource_util as lsu


class _FakeResponse:
    def __init__(
        self,
        status_code: int,
        payload: dict[str, Any],
        headers: dict[str, str] | None = None,
    ) -> None:
        """Build a lightweight mock response object for GraphQL tests."""
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}

    def json(self) -> dict[str, Any]:
        """Return the JSON payload body."""
        return self._payload

    def raise_for_status(self) -> None:
        """Raise HTTPError for non-retriable error status codes."""
        if self.status_code >= 400 and self.status_code != 429:
            raise requests.HTTPError(f"HTTP {self.status_code}")


def test_graphql_client_normalizes_domain_and_sends_auth_header() -> None:
    """Verify endpoint normalization and bearer auth header composition."""
    fake_session = MagicMock()
    fake_session.post.return_value = _FakeResponse(
        200,
        {"data": {"ok": True}},
        headers={"x-request-id": "req-1"},
    )

    client = lsu.LightSourceGraphQLClient(
        endpoint="lightsource.ai",
        api_key="secret",
        session=fake_session,
        max_retries=0,
    )

    data, request_id = client.execute("query { ok }", {"a": 1})

    assert client.endpoint == "https://api.lightsource.ai/graphql"
    assert data == {"ok": True}
    assert request_id == "req-1"
    call_kwargs = fake_session.post.call_args.kwargs
    assert call_kwargs["headers"]["Authorization"] == "Bearer secret"
    assert call_kwargs["json"]["variables"] == {"a": 1}


def test_graphql_client_can_disable_graphql_error_retries() -> None:
    """Verify GraphQL retries can be disabled for mutation style requests."""
    fake_session = MagicMock()
    fake_session.post.return_value = _FakeResponse(
        200,
        {"errors": [{"message": "not editable"}]},
    )
    client = lsu.LightSourceGraphQLClient(
        endpoint="https://api.example/graphql",
        api_key="secret",
        session=fake_session,
        max_retries=3,
    )

    with pytest.raises(lsu.GraphQLRequestError):
        client.execute("mutation { commit }", retry_graphql_errors=False)

    assert fake_session.post.call_count == 1


def test_build_source_query_accepts_select_and_create_table() -> None:
    """Verify source query derivation for SELECT and CREATE TABLE SQL."""
    build_source_query = getattr(lsu, "_build_source_query")
    assert build_source_query("select * from DB.SCHEMA.TABLE;") == (
        "select * from DB.SCHEMA.TABLE"
    )
    assert (
        build_source_query(
            "create or replace transient table PROD.DIM.ITEM (id int);"
        )
        == "SELECT * FROM PROD.DIM.ITEM"
    )


def test_fetch_rows_with_incremental_filters_by_watermark(
    tmp_path: Path,
) -> None:
    """Verify incremental row filtering by discovered watermark column."""
    sql_file = tmp_path / "source.sql"
    sql_file.write_text("select * from source", encoding="utf-8")
    cursor = MagicMock()
    cursor.description = [("SKU",), ("LAST_UPDATE_DATE",)]
    cursor.fetchall.return_value = [
        ("old", "2026-01-01T00:00:00Z"),
        ("new", "2026-02-01T00:00:00Z"),
    ]
    connection = MagicMock()
    connection.cursor.return_value = cursor

    fetch_rows_with_incremental = getattr(lsu, "_fetch_rows_with_incremental")
    rows, latest_seen_ts, watermark_col = fetch_rows_with_incremental(
        connection,
        sql_file,
        datetime(2026, 1, 15, tzinfo=timezone.utc),
        full_refresh=False,
    )

    assert rows == [{"sku": "new", "last_update_date": "2026-02-01T00:00:00Z"}]
    assert latest_seen_ts == datetime(2026, 2, 1, tzinfo=timezone.utc)
    assert watermark_col == "last_update_date"
    cursor.execute.assert_called_once_with("select * from source")
    cursor.close.assert_called_once_with()


def test_push_stats_add_carries_request_id() -> None:
    """Verify PushStats aggregation carries the latest request identifier."""
    stats = lsu.PushStats(rows_read=1, rows_sent=1, rows_success=1)

    stats.add(
        lsu.PushStats(
            rows_read=2, rows_sent=2, rows_failed=1, request_id="req-2"
        )
    )

    assert stats.rows_read == 3
    assert stats.rows_sent == 3
    assert stats.rows_success == 1
    assert stats.rows_failed == 1
    assert stats.request_id == "req-2"
