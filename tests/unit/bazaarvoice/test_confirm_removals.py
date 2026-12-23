"""Unit tests for the check that a row to flag is gone from its page."""

import io
import logging
import pathlib
from typing import Any, Iterator
from unittest import mock

import pytest

from sharkninja.bazaarvoice import _api, _constants, _snowflake
from sharkninja.common import snowflake as sn_snowflake

_REGION = _constants.REGIONS[2]


class TestFindReviewsOnPages:
    """Tests for the API lookup of the rows that a page still shows."""

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_asks_each_page_for_its_ids(
        self, mock_get: mock.MagicMock
    ) -> None:
        """The lookup uses the page filter of the pull and the row ids."""
        mock_get.return_value = _response([])

        _api.find_reviews_on_pages(
            "passkey", [("R1", "AE1051C", "AE1051C")], mock.MagicMock()
        )

        params = mock_get.call_args.kwargs["params"]
        assert params["Filter"] == ["ProductId:eq:AE1051C", "Id:eq:R1"]
        assert params["Limit"] == _constants.PAGE_SIZE

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_returns_only_rows_that_the_page_shows(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A review that the API returns stays on the page. Other rows go."""
        mock_get.return_value = _response(
            [{"Id": "R1", "ProductId": "AE1051C"}]
        )
        rows = [
            ("R1", "AE1051C", "AE1051C"),
            ("R2", "AE1051C", "AE1051C"),
        ]

        shown = _api.find_reviews_on_pages("passkey", rows, mock.MagicMock())

        assert shown == {("R1", "AE1051C", "AE1051C")}

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_stale_product_id_stays_on_the_list(
        self, mock_get: mock.MagicMock
    ) -> None:
        """The page shows R1 under a new product id. The row under the old
        id is a stale copy, so the run still flags it."""
        mock_get.return_value = _response([{"Id": "R1", "ProductId": "NEW"}])
        rows = [("R1", "OLD", "AE1051C"), ("R1", "NEW", "AE1051C")]

        shown = _api.find_reviews_on_pages("passkey", rows, mock.MagicMock())

        assert shown == {("R1", "NEW", "AE1051C")}
        assert mock_get.call_args.kwargs["params"]["Filter"][1] == "Id:eq:R1"

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_splits_a_long_id_list(self, mock_get: mock.MagicMock) -> None:
        """A request asks for at most one page of ids."""
        mock_get.return_value = _response([])
        rows = [
            (f"R{i}", "AE1051C", "AE1051C")
            for i in range(_constants.PAGE_SIZE + 1)
        ]

        _api.find_reviews_on_pages("passkey", rows, mock.MagicMock())

        assert mock_get.call_count == 2

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_no_row_makes_no_request(self, mock_get: mock.MagicMock) -> None:
        """An empty list needs no lookup."""
        assert not _api.find_reviews_on_pages("passkey", [], mock.MagicMock())
        mock_get.assert_not_called()


class TestIncompleteAnswers:
    """Tests that an incomplete API response keeps every row."""

    _ROWS = [("R1", "AE1051C", "AE1051C"), ("R2", "AE1051C", "AE1051C")]

    @pytest.mark.parametrize(
        "body",
        [
            {"TotalResults": 1, "Results": []},
            {"TotalResults": None, "Results": []},
            {"TotalResults": "", "Results": []},
            {"Results": []},
            {"TotalResults": 1, "Results": [{"Id": "R1"}]},
            {"TotalResults": 2, "Results": [{"Id": "R1", "ProductId": "X"}]},
            {"TotalResults": 0},
            {"TotalResults": 0, "Results": None},
        ],
    )
    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_keeps_every_row_of_the_request(
        self, mock_get: mock.MagicMock, body: dict[str, Any]
    ) -> None:
        """The run never flags a row on a doubtful answer."""
        response = _response([])
        response.json.return_value = body
        mock_get.return_value = response
        logger = mock.MagicMock()

        shown = _api.find_reviews_on_pages("passkey", self._ROWS, logger)

        assert shown == set(self._ROWS)
        assert logger.warning.called


class TestStagedRemovals:
    """Tests for the client methods that read and edit the list to flag."""

    def test_reads_every_batch_of_the_list(self) -> None:
        """The client reads each staged row as its full key."""
        client, _ = _client()
        spooled = sn_snowflake.SpooledRows(
            row_count=2,
            batch_count=2,
            batches=iter([[("R1", "P1", "S1")], [("R2", "P2", "S2")]]),
        )
        with mock.patch.object(
            _snowflake.Client, "stream_domain_query", return_value=spooled
        ) as mock_stream:
            rows = client.select_staged_removals(_REGION)

        assert rows == [("R1", "P1", "S1"), ("R2", "P2", "S2")]
        assert mock_stream.call_args.args == (
            "select_staged_removals",
            {"removed_table_name": _REGION.removed_table},
        )

    def test_unstages_in_escaped_batches(self) -> None:
        """Each DELETE holds one batch. A quote stays inside its value."""
        client, connection = _client()
        rows = [
            (f"R{i}", "P'1", "S1")
            for i in range(_constants.UNSTAGE_BATCH_SIZE + 1)
        ]

        removed = client.unstage_removals(_REGION, rows)

        assert removed == 2
        assert len(connection.scripts) == 2
        assert "('R0', 'P''1', 'S1')" in connection.scripts[0]
        assert _REGION.removed_table in connection.scripts[1]

    def test_a_backslash_stays_inside_its_value(self) -> None:
        """Snowflake reads a backslash as an escape, so the client doubles
        it."""
        client, connection = _client()

        client.unstage_removals(_REGION, [("R\\1", "P1", "S1")])

        assert "('R\\\\1', 'P1', 'S1')" in connection.scripts[0]

    def test_the_delete_matches_the_full_key(self) -> None:
        """The DELETE uses the key of the MERGE, so a stale copy stays."""
        sql = (
            pathlib.Path(_snowflake.__file__).parent
            / "sql"
            / "unstage_removals.sql"
        ).read_text(encoding="utf-8")

        assert "removed.review_id = on_page.review_id" in sql
        assert "removed.product_id = on_page.product_id" in sql
        assert "removed.reference_sku = on_page.reference_sku" in sql

    def test_asks_only_about_rows_spelled_as_the_catalog(self) -> None:
        """The API ignores case, so the run asks only about rows in the
        catalog spelling. An absent product has none, so it asks about all."""
        sql = (
            pathlib.Path(_snowflake.__file__).parent
            / "sql"
            / "select_staged_removals.sql"
        ).read_text(encoding="utf-8")

        assert "WHERE page_key IS NULL OR reference_sku = page_key" in sql


def _response(results: list[dict[str, str]]) -> mock.MagicMock:
    """A mock requests.Response with the given reviews."""
    response = mock.MagicMock()
    response.status_code = 200
    response.json.return_value = {
        "TotalResults": len(results),
        "Results": results,
    }
    response.headers = {}
    return response


@pytest.fixture(autouse=True)
def _reset_rate_limiters() -> None:
    """Clears the per-key limiters so pacing never leaks between tests."""
    _api.RATE_LIMITERS.clear()


class _FakeConnection:
    """Records each rendered script. It answers that it removed one row."""

    def __init__(self) -> None:
        self.scripts: list[str] = []

    def execute_stream(
        self, stream: io.StringIO
    ) -> Iterator[list[tuple[Any, ...]]]:
        """One cursor with a count of one row for each script."""
        self.scripts.append(stream.read())
        return iter([[(1,)]])


def _client() -> tuple[_snowflake.Client, _FakeConnection]:
    connection = _FakeConnection()
    client = _snowflake.Client(
        logging.getLogger("test"), connection  # type: ignore[arg-type]
    )
    return client, connection
