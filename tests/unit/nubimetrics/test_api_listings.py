"""Unit tests for sharkninja.nubimetrics._api: fetching Sales-Listings.

Request shape, pagination, the listing-id guard, category de-duplication and
the vendor's no-data answer. The streaming and concurrency machinery is in
test_api_streaming.py; the Categories endpoint is in test_api.py.
"""

import threading
import time
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.nubimetrics import _api, _client, _constants

from ._helpers import SITE, mock_response, site_request


class TestFetchSalesListings:
    """The paginated listings fan-out."""

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_tags_records_with_the_merge_key(
        self, mock_get: MagicMock
    ) -> None:
        """Each record carries the four columns the MERGE keys on."""
        mock_get.return_value = mock_response(
            200, json_body=[{"id": "listing-1", "brand": "SHARK"}]
        )
        records = list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA4337",),
                ("2026-08-01",),
            )
        )
        assert len(records) == 1
        record = records[0]
        assert record[_constants.SITE_ID_COLUMN] == SITE.site_id
        assert record[_constants.CATEGORY_ID_COLUMN] == "MLA4337"
        assert record[_constants.REPORT_MONTH_COLUMN] == "2026-08-01"
        assert record[_constants.LISTING_ID_COLUMN] == "listing-1"
        assert record[_constants.DATA_COLUMN]["brand"] == "SHARK"

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_sends_all_four_query_params(self, mock_get: MagicMock) -> None:
        """The documented request shape, including the monthly Date."""
        mock_get.return_value = mock_response(200, json_body=[])
        list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA4337",),
                ("2026-08-01",),
            )
        )
        params = mock_get.call_args.kwargs["params"]
        assert params[_constants.DATE_PARAM] == "2026-08-01"
        assert params[_constants.CATEGORY_ID_PARAM] == "MLA4337"
        assert params[_constants.SITE_ID_PARAM] == SITE.site_id
        assert params[_constants.SELLER_ID_PARAM] == "123"

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_follows_the_continuation_token(self, mock_get: MagicMock) -> None:
        """Pages are followed until the token clears."""
        mock_get.side_effect = [
            mock_response(
                200,
                headers={"ContinuationToken": "page-2"},
                json_body=[{"id": "1"}],
            ),
            mock_response(200, json_body=[{"id": "2"}]),
        ]
        records = list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA4337",),
                ("2026-08-01",),
            )
        )
        assert len(records) == 2
        assert mock_get.call_count == 2

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_sends_the_token_as_a_request_header(
        self, mock_get: MagicMock
    ) -> None:
        """The token travels as a header, per the documented request."""
        mock_get.side_effect = [
            mock_response(
                200,
                headers={"ContinuationToken": "page-2"},
                json_body=[{"id": "1"}],
            ),
            mock_response(200, json_body=[]),
        ]
        list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA4337",),
                ("2026-08-01",),
            )
        )
        second_call_headers = mock_get.call_args_list[1].kwargs["headers"]
        assert (
            second_call_headers[_constants.CONTINUATION_TOKEN_HEADER]
            == "page-2"
        )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_first_call_sends_no_token(self, mock_get: MagicMock) -> None:
        """The vendor documents the first call as carrying no token."""
        mock_get.return_value = mock_response(200, json_body=[])
        list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA4337",),
                ("2026-08-01",),
            )
        )
        headers = mock_get.call_args.kwargs["headers"]
        assert _constants.CONTINUATION_TOKEN_HEADER not in headers

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_an_empty_page_holding_a_token_fails(
        self, mock_get: MagicMock
    ) -> None:
        """An empty page the vendor says has more after it is a truncation.

        It also cannot spin: the failure lands on the first page, so a token
        that never clears is bounded by the raise rather than by the cap.
        """
        mock_get.return_value = mock_response(
            200, headers={"ContinuationToken": "always"}, json_body=[]
        )
        with pytest.raises(RuntimeError, match="TRUNCATED"):
            list(
                _api.iter_sales_listings(
                    site_request(
                        _client.RunBudget(max_calls=1_000), MagicMock()
                    ),
                    ("MLA4337",),
                    ("2026-08-01",),
                )
            )
        assert mock_get.call_count == 1

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_page_cap_bounds_a_token_that_never_clears(
        self, mock_get: MagicMock
    ) -> None:
        """The cap stops a non-clearing token, and reaching it fails.

        Reaching the cap means either a token that never cleared or a category
        far larger than anything measured, and neither may load as if it were
        the whole month.
        """
        mock_get.return_value = mock_response(
            200,
            headers={"ContinuationToken": "always"},
            json_body=[{"id": "1"}],
        )
        with patch.object(_constants, "MIN_REQUEST_INTERVAL_SECONDS", 0.0):
            with pytest.raises(RuntimeError, match="page cap"):
                list(
                    _api.iter_sales_listings(
                        site_request(
                            _client.RunBudget(max_calls=10_000), MagicMock()
                        ),
                        ("MLA4337",),
                        ("2026-08-01",),
                    )
                )
        assert mock_get.call_count == _constants.MAX_PAGES_PER_CATEGORY

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_covers_every_category_once(self, mock_get: MagicMock) -> None:
        """One call per category, for one month only.

        The fan-out fetches exactly the months it is given and invents none.
        There are no partitions: months_to_fetch decides them and can hand one
        run two months, so what this pins is that the fan-out does not add a
        month of its own on top - an earlier version fetched the previous month
        here as well, doubling the API spend of every run.
        """
        mock_get.return_value = mock_response(200, json_body=[{"id": "1"}])
        records = list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA1", "MLA2", "MLA3"),
                ("2026-08-01",),
            )
        )
        assert mock_get.call_count == 3
        assert len(records) == 3
        assert {
            record[_constants.REPORT_MONTH_COLUMN] for record in records
        } == {"2026-08-01"}

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_source_row_is_an_ordinal_within_each_category(
        self, mock_get: MagicMock
    ) -> None:
        """The MERGE's dedup tiebreak must actually break ties.

        _retrieved_at is one value for the whole run, so ordering by it leaves
        every duplicate tied and Snowflake picks arbitrarily. _source_row is
        the ordinal that makes the choice deterministic.

        Scoped per category, not globally: the MERGE key always shares one
        category, so within-category order is all that is needed - and a
        global counter could not be deterministic now that categories are
        fetched concurrently.
        """
        mock_get.return_value = mock_response(
            200, json_body=[{"id": "1"}, {"id": "2"}]
        )
        records = list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA1", "MLA2"),
                ("2026-08-01",),
            )
        )
        by_category: dict[str, list[int]] = {}
        for record in records:
            by_category.setdefault(
                record[_constants.CATEGORY_ID_COLUMN], []
            ).append(record[_constants.SOURCE_ROW_KEY])
        assert len(records) == 4
        assert len(by_category) == 2
        for ordinals in by_category.values():
            assert sorted(ordinals) == [0, 1]

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_full_page_without_a_token_warns_of_truncation(
        self, mock_get: MagicMock
    ) -> None:
        """A page filled to PAGE_SIZE with no token means a missed token.

        Stopping quietly there would load 200 of an unknown total and report
        success, biasing every downstream share metric invisibly.
        """
        mock_get.return_value = mock_response(
            200,
            json_body=[{"id": str(i)} for i in range(_constants.PAGE_SIZE)],
        )
        logger = MagicMock()
        list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), logger),
                ("MLA4337",),
                ("2026-08-01",),
            )
        )
        assert any(
            "TRUNCATED" in str(call) for call in logger.warning.call_args_list
        )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_short_page_without_a_token_does_not_warn(
        self, mock_get: MagicMock
    ) -> None:
        """A partial page is the normal end of a category."""
        mock_get.return_value = mock_response(200, json_body=[{"id": "1"}])
        logger = MagicMock()
        list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), logger),
                ("MLA4337",),
                ("2026-08-01",),
            )
        )
        assert not any(
            "TRUNCATED" in str(call) for call in logger.warning.call_args_list
        )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_missing_listing_id_now_raises(self, mock_get: MagicMock) -> None:
        """Superseded expectation, kept as the record of a fixed bug.

        This used to assert a blank listing_id loaded as an empty string.
        Since listing_id is part of the MERGE key, that silently collapsed a
        whole category-month to one row. See
        TestListingIdIsPartOfTheMergeKey for the full coverage.
        """
        mock_get.return_value = mock_response(200, json_body=[{"brand": "X"}])
        with pytest.raises(RuntimeError, match="no usable id"):
            list(
                _api.iter_sales_listings(
                    site_request(
                        _client.RunBudget(max_calls=1_000), MagicMock()
                    ),
                    ("MLA4337",),
                    ("2026-08-01",),
                )
            )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_budget_exhaustion_aborts_the_fan_out(
        self, mock_get: MagicMock
    ) -> None:
        """A run stops rather than partially loading a market."""
        mock_get.return_value = mock_response(200, json_body=[{"id": "1"}])
        with pytest.raises(_client.BudgetExceededError):
            list(
                _api.iter_sales_listings(
                    site_request(_client.RunBudget(max_calls=2), MagicMock()),
                    ("MLA1", "MLA2", "MLA3"),
                    ("2026-08-01",),
                )
            )


class TestLaziness:
    """The listings fetch must be lazy, not merely return an iterator.

    A market-month is streamed straight to S3, so nothing may materialize the
    whole set: the vendor's page and continuation caps together permit far more
    listings than a Dagster step could hold.
    """

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_no_request_is_made_until_consumed(
        self, mock_get: MagicMock
    ) -> None:
        """Building the generator alone must not call the API."""
        mock_get.return_value = mock_response(200, json_body=[{"id": "1"}])
        records = _api.iter_sales_listings(
            site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
            ("MLA1", "MLA2"),
            ("2026-08-01",),
        )
        mock_get.assert_not_called()
        next(records)
        assert mock_get.call_count == 1

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_concurrency_is_bounded_by_the_constant(
        self, mock_get: MagicMock
    ) -> None:
        """No more than MAX_CONCURRENT_CATEGORIES requests are ever in flight.

        Replaces an earlier assertion that one next() caused exactly one call.
        That held while categories were sequential; with a worker pool it is a
        race, and asserting it would be flaky rather than meaningful.
        """
        in_flight = 0
        high_water = 0
        lock = threading.Lock()

        def slow_get(*_args: Any, **_kwargs: Any) -> MagicMock:
            nonlocal in_flight, high_water
            with lock:
                in_flight += 1
                high_water = max(high_water, in_flight)
            time.sleep(0.02)
            with lock:
                in_flight -= 1
            return mock_response(200, json_body=[{"id": "1"}])

        mock_get.side_effect = slow_get
        categories = tuple(
            f"MLA{i}" for i in range(_constants.MAX_CONCURRENT_CATEGORIES * 3)
        )
        # The throttle spaces starts 0.15s apart while this mock serves in
        # 0.02s, so nothing would ever overlap and the test would measure the
        # clock rather than the pool. Real calls take 7.7s, far longer than the
        # spacing, which is why concurrency is real in production.
        with patch.object(_constants, "MIN_REQUEST_INTERVAL_SECONDS", 0.0):
            list(
                _api.iter_sales_listings(
                    site_request(
                        _client.RunBudget(max_calls=10_000), MagicMock()
                    ),
                    categories,
                    ("2026-08-01",),
                )
            )
        assert high_water <= _constants.MAX_CONCURRENT_CATEGORIES
        assert high_water > 1, "no concurrency observed"

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_source_row_restarts_per_category(
        self, mock_get: MagicMock
    ) -> None:
        """Per category, which is the grain the MERGE tiebreak needs."""
        mock_get.return_value = mock_response(
            200, json_body=[{"id": "1"}, {"id": "2"}]
        )
        records = list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA1", "MLA2"),
                ("2026-08-01",),
            )
        )
        by_category: dict[str, list[int]] = {}
        for record in records:
            by_category.setdefault(
                record[_constants.CATEGORY_ID_COLUMN], []
            ).append(record[_constants.SOURCE_ROW_KEY])
        assert len(by_category) == 2
        for ordinals in by_category.values():
            assert sorted(ordinals) == [0, 1]


class TestListingIdIsPartOfTheMergeKey:
    """A blank listing id is fatal, not cosmetic.

    listing_id takes part in the MERGE key, so rows sharing a blank id are
    duplicates of one key and the dedup QUALIFY keeps exactly one. Loading a
    single row per category-month while reporting the full record count is far
    worse than failing the partition.
    """

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_pascal_case_id_is_read(self, mock_get: MagicMock) -> None:
        """A .NET serializer may emit Id rather than id."""
        mock_get.return_value = mock_response(
            200, json_body=[{"Id": "listing-1"}]
        )
        records = list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA1",),
                ("2026-08-01",),
            )
        )
        assert records[0][_constants.LISTING_ID_COLUMN] == "listing-1"

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_all_ids_missing_raises(self, mock_get: MagicMock) -> None:
        """Every listing lacking an id is a schema mismatch, not sloppiness."""
        mock_get.return_value = mock_response(
            200, json_body=[{"brand": "X"}, {"brand": "Y"}]
        )
        with pytest.raises(RuntimeError, match="no usable id"):
            list(
                _api.iter_sales_listings(
                    site_request(
                        _client.RunBudget(max_calls=1_000), MagicMock()
                    ),
                    ("MLA1",),
                    ("2026-08-01",),
                )
            )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_a_single_blank_id_is_dropped_not_fatal(
        self, mock_get: MagicMock
    ) -> None:
        """One bad listing must not block the good rows beside it.

        Raising on a single blank id would fail the whole partition, and every
        retry would re-fetch the same data and fail identically - blocking
        thousands of good rows over one, at a full budget per attempt.
        """
        # PAGE_SIZE-sized, so the rate IS judged and 1/300 = 0.33% still
        # sits under the 1% allowance - the stronger of the two paths.
        listings: list[dict[str, Any]] = [
            {"id": str(i)} for i in range(_constants.PAGE_SIZE)
        ]
        listings[7] = {"id": None}
        mock_get.return_value = mock_response(200, json_body=listings)
        logger = MagicMock()
        records = list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), logger),
                ("MLA1",),
                ("2026-08-01",),
            )
        )
        assert len(records) == _constants.PAGE_SIZE - 1
        assert all(record[_constants.LISTING_ID_COLUMN] for record in records)
        assert any(
            "no usable id" in str(call)
            for call in logger.warning.call_args_list
        )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_many_blank_ids_raise(self, mock_get: MagicMock) -> None:
        """Above the threshold the cause is systemic, so the run fails.

        Needs at least one page's worth of listings for the rate to be judged
        at all - PAGE_SIZE, so the sample is sized from it rather than a
        literal that a page-size correction would silently invalidate.
        20 blank of 400 is 5%, well over the 1% allowance.
        """
        sample = _constants.PAGE_SIZE + 100
        listings = [{"id": str(i)} for i in range(sample)]
        for index in range(20):
            listings[index] = {"id": ""}
        mock_get.return_value = mock_response(200, json_body=listings)
        with pytest.raises(RuntimeError, match="above the"):
            list(
                _api.iter_sales_listings(
                    site_request(
                        _client.RunBudget(max_calls=1_000), MagicMock()
                    ),
                    ("MLA1",),
                    ("2026-08-01",),
                )
            )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_dropped_rows_do_not_share_a_source_row(
        self, mock_get: MagicMock
    ) -> None:
        """A dropped row leaves a gap; no two loaded rows share an ordinal.

        The ordinal is the enumerate index over everything the vendor sent, so
        dropping the blank-id listing at index 1 leaves 1 unused rather than
        renumbering. That is deliberate: uniqueness is what the MERGE tiebreak
        needs, and density would mean re-deriving ordinals after every drop.
        """
        listings: list[dict[str, Any]] = [
            {"id": str(i)} for i in range(_constants.PAGE_SIZE)
        ]
        listings[1] = {"id": None}
        mock_get.return_value = mock_response(200, json_body=listings)
        records = list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA1",),
                ("2026-08-01",),
            )
        )
        ordinals = sorted(r[_constants.SOURCE_ROW_KEY] for r in records)
        # Unique and increasing, which is all the MERGE tiebreak needs. Not
        # dense: the ordinal is the row's true position in the source, so the
        # dropped listing leaves its index unused.
        assert len(set(ordinals)) == len(ordinals) == _constants.PAGE_SIZE - 1
        assert ordinals == sorted(ordinals)
        assert 1 not in ordinals


class TestCategoryIdIsStripped:
    """The id that reaches the query param must be the one drift compared.

    category_ids strips before the drift comparison, but the listings fan-out
    builds its CategoryId params from the record column. Leaving that column
    unstripped meant a padded id passed the drift check yet keyed that
    category's rows differently from every prior month's.
    """

    def test_record_column_is_stripped(self) -> None:
        """The column the fan-out reads carries no padding."""
        records = _api.to_category_records(SITE, [{"categoryId": " MLA4337 "}])
        assert records[0][_constants.CATEGORY_ID_COLUMN] == "MLA4337"

    def test_record_column_agrees_with_category_ids(self) -> None:
        """Both paths produce the same value for the same payload."""
        payload = [{"categoryId": "MLA4337 "}]
        from_records = _api.to_category_records(SITE, payload)[0][
            _constants.CATEGORY_ID_COLUMN
        ]
        assert (from_records,) == _api.category_ids(payload)
