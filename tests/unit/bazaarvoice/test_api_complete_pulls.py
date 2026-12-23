"""Unit tests for the catalog totals and the complete product pulls."""

import json
import pathlib
from typing import Any, Optional
from unittest import mock

import pytest
import requests

from sharkninja.bazaarvoice import _api, _constants


class TestCatalogScanTotals:
    """Tests for the review totals that the catalog scan records. A wrong
    total pulls or flags the wrong pages."""

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_records_every_total_and_the_changed_products(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Stats gives the page total. FilteredStats gives the window count."""
        mock_get.return_value = _response(
            {
                "TotalResults": 3,
                "Results": [
                    {
                        "Id": "AE1051C",
                        "ReviewStatistics": {"TotalReviewCount": 448},
                        "FilteredReviewStatistics": {"TotalReviewCount": 2},
                    },
                    {
                        "Id": "hd430",
                        "ReviewStatistics": {"TotalReviewCount": 7},
                        "FilteredReviewStatistics": {"TotalReviewCount": 0},
                    },
                    {"Id": "NO_REVIEWS"},
                ],
            }
        )

        scan = _api.scan_catalog("passkey", 1, 2, mock.MagicMock())

        assert scan.review_totals == {
            "AE1051C": 448,
            "hd430": 7,
            "NO_REVIEWS": _constants.UNKNOWN_COUNT,
        }
        assert scan.changed == ["AE1051C"]
        assert scan.is_stable
        assert mock_get.call_args.kwargs["params"]["Stats"] == "Reviews"

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_total_that_moves_marks_the_scan_unstable(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A product added mid-scan shifts the pages after it."""
        mock_get.side_effect = [
            _response(
                {
                    "TotalResults": 150,
                    "Results": [{"Id": f"P{i}"} for i in range(100)],
                }
            ),
            _response(
                {
                    "TotalResults": 151,
                    "Results": [{"Id": f"P{i}"} for i in range(100, 151)],
                }
            ),
        ]
        logger = mock.MagicMock()

        scan = _api.scan_catalog("passkey", 1, 2, logger)

        assert not scan.is_stable
        assert logger.warning.called

    @pytest.mark.parametrize("second_page", [range(50, 100), range(50, 150)])
    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_repeated_id_marks_the_scan_unstable(
        self, mock_get: mock.MagicMock, second_page: range
    ) -> None:
        """Rows moved between pages, even when the unique ids match the
        total."""
        mock_get.side_effect = [
            _response(
                {
                    "TotalResults": 150,
                    "Results": [{"Id": f"P{i}"} for i in page],
                }
            )
            for page in (range(100), second_page)
        ]

        scan = _api.scan_catalog("passkey", 1, 2, mock.MagicMock())

        assert not scan.is_stable

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_the_incremental_fetch_returns_its_scan_and_counts(
        self, mock_get: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """The run reuses the scan, so it never walks the catalog twice."""

        def _route(url: str, **_: Any) -> mock.MagicMock:
            if url == _constants.PRODUCTS_ENDPOINT:
                return _response(
                    {
                        "TotalResults": 1,
                        "Results": [
                            {
                                "Id": "FS301",
                                "ReviewStatistics": {"TotalReviewCount": 9},
                                "FilteredReviewStatistics": {
                                    "TotalReviewCount": 2
                                },
                            }
                        ],
                    }
                )
            return _review_page(2, range(2), "FS301")

        mock_get.side_effect = _route

        result = _api.fetch_reviews_modified_between(
            "passkey", 1, 2, tmp_path, mock.MagicMock()
        )

        assert result.scan.review_totals == {"FS301": 9}
        assert result.written == _api.WrittenReviews(rows=2, products=1)
        catalog_calls = [
            call
            for call in mock_get.call_args_list
            if call.args[0] == _constants.PRODUCTS_ENDPOINT
        ]
        assert len(catalog_calls) == 1


class TestCompleteProductPull:
    """Tests for the pull of every review on a product page. A partial
    pull must never count as a complete one."""

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_pulls_with_no_date_filter_over_a_unique_order(
        self, mock_get: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """A late or old review is on the page, whatever its date."""
        mock_get.return_value = _review_page(2, range(2))

        _api.fetch_complete_reviews(
            "passkey", ["AE1051C"], [], tmp_path, mock.MagicMock()
        )

        params = mock_get.call_args.kwargs["params"]
        assert params["Filter"] == ["ProductId:eq:AE1051C"]
        assert params["Sort"] == "Id:asc"

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_writes_the_marker_in_the_same_file_as_the_reviews(
        self, mock_get: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """The marker never loads without the reviews of its page."""
        mock_get.return_value = _review_page(2, range(2))

        written = _api.fetch_complete_reviews(
            "passkey", ["AE1051C"], [], tmp_path, mock.MagicMock()
        )

        files = _written(tmp_path)
        assert len(files) == 1
        assert files[0][-1] == {_constants.RECONCILED_PRODUCT_KEY: "AE1051C"}
        assert [row.get("_ReferenceProductId") for row in files[0][:2]] == [
            "AE1051C",
            "AE1051C",
        ]
        assert written == _api.WrittenReviews(rows=3, products=1)

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_page_with_no_reviews_still_gets_a_marker(
        self, mock_get: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """The marker lets the run flag every row of an emptied page."""
        mock_get.return_value = _response({"TotalResults": 0, "Results": []})

        written = _api.fetch_complete_reviews(
            "passkey", ["EMPTIED"], [], tmp_path, mock.MagicMock()
        )

        assert _written(tmp_path) == [
            [{_constants.RECONCILED_PRODUCT_KEY: "EMPTIED"}]
        ]
        assert written.products == 1

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_moving_total_is_pulled_again(
        self, mock_get: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """A new review shifts rows between pages during the pull."""
        mock_get.side_effect = [
            _review_page(150, range(100)),
            _review_page(149, range(100, 149)),
            _review_page(150, range(100)),
            _review_page(150, range(100, 150)),
        ]

        written = _api.fetch_complete_reviews(
            "passkey", ["AE1051C"], [], tmp_path, mock.MagicMock()
        )

        assert written == _api.WrittenReviews(rows=151, products=1)

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_page_that_keeps_moving_is_skipped(
        self, mock_get: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """No rows and no marker, so no row on the page is flagged."""
        mock_get.side_effect = [
            _review_page(150, range(100)),
            _review_page(149, range(100, 149)),
        ] * _constants.COMPLETE_PULL_ATTEMPTS
        logger = mock.MagicMock()

        written = _api.fetch_complete_reviews(
            "passkey", ["AE1051C"], [], tmp_path, logger
        )

        assert written == _api.WrittenReviews(rows=0, products=0)
        assert not _written(tmp_path)
        warnings = " ".join(str(call) for call in logger.warning.mock_calls)
        assert "AE1051C" in warnings
        assert "Skipped %d of %d products" in warnings

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_duplicate_review_is_not_complete(
        self, mock_get: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """The API served one review twice and so left another one out."""
        mock_get.side_effect = [
            _review_page(150, range(100)),
            _review_page(150, range(50, 100)),
        ] * _constants.COMPLETE_PULL_ATTEMPTS

        written = _api.fetch_complete_reviews(
            "passkey", ["AE1051C"], [], tmp_path, mock.MagicMock()
        )

        assert written.products == 0

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_an_empty_page_is_retried_then_skipped(
        self, mock_get: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """A short page skips one product instead of failing the run."""
        mock_get.side_effect = [
            _review_page(150, range(100)),
            _response({"TotalResults": 150, "Results": []}),
        ] * _constants.COMPLETE_PULL_ATTEMPTS

        written = _api.fetch_complete_reviews(
            "passkey", ["AE1051C"], [], tmp_path, mock.MagicMock()
        )

        assert written.products == 0
        assert mock_get.call_count == 2 * _constants.COMPLETE_PULL_ATTEMPTS

    @mock.patch("sharkninja.bazaarvoice._api.time.sleep")
    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_an_api_outage_still_fails_the_run(
        self,
        mock_get: mock.MagicMock,
        _mock_sleep: mock.MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """The run skips only a moving page. A broken API fails the run."""
        mock_get.side_effect = requests.exceptions.ConnectionError("refused")

        with pytest.raises(RuntimeError, match="ConnectionError"):
            _api.fetch_complete_reviews(
                "passkey", ["AE1051C"], [], tmp_path, mock.MagicMock()
            )

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_absent_products_get_markers_without_a_request(
        self, mock_get: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """A product that left the catalog has no page to pull."""
        written = _api.fetch_complete_reviews(
            "passkey", [], ["GONE1", "GONE2"], tmp_path, mock.MagicMock()
        )

        assert _written(tmp_path) == [
            [
                {
                    _constants.RECONCILED_PRODUCT_KEY: "GONE1",
                    _constants.ABSENT_PRODUCT_KEY: True,
                },
                {
                    _constants.RECONCILED_PRODUCT_KEY: "GONE2",
                    _constants.ABSENT_PRODUCT_KEY: True,
                },
            ]
        ]
        assert written == _api.WrittenReviews(rows=2, products=0)
        assert not mock_get.called

    @pytest.mark.parametrize(
        "body",
        [
            {"Results": []},
            {"TotalResults": None, "Results": []},
            {"TotalResults": "", "Results": []},
            {"TotalResults": 0},
            {"TotalResults": 0, "Results": None},
        ],
    )
    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_an_unknown_total_is_not_complete(
        self,
        mock_get: mock.MagicMock,
        body: dict[str, Any],
        tmp_path: pathlib.Path,
    ) -> None:
        """An unknown total or result list never passes as an empty page."""
        mock_get.return_value = _response(body)

        written = _api.fetch_complete_reviews(
            "passkey", ["AE1051C"], [], tmp_path, mock.MagicMock()
        )

        assert written.products == 0
        assert not _written(tmp_path)

    @pytest.mark.parametrize("key", ["Id", "ProductId"])
    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_review_with_no_merge_key_is_not_complete(
        self, mock_get: mock.MagicMock, key: str, tmp_path: pathlib.Path
    ) -> None:
        """The MERGE skips such a row, so its review would look removed."""
        review = {"Id": "R1", "ProductId": "AE1051C"}
        del review[key]
        mock_get.return_value = _response(
            {"TotalResults": 1, "Results": [review]}
        )

        written = _api.fetch_complete_reviews(
            "passkey", ["AE1051C"], [], tmp_path, mock.MagicMock()
        )

        assert written.products == 0

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_total_sent_as_text_still_counts(
        self, mock_get: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """A numeric text total bounds the walk like a number."""
        mock_get.return_value = _review_page(1, range(1))
        mock_get.return_value.json.return_value["TotalResults"] = "1"

        written = _api.fetch_complete_reviews(
            "passkey", ["AE1051C"], [], tmp_path, mock.MagicMock()
        )

        assert written.products == 1

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_an_unknown_total_fails_an_incremental_walk(
        self, mock_get: mock.MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """Without a total, a changed product could lose its later reviews."""
        changed = {
            "Id": "P1",
            "FilteredReviewStatistics": {"TotalReviewCount": 1},
        }
        mock_get.side_effect = [
            _response({"TotalResults": 1, "Results": [changed]}),
            _response({"Results": [{"Id": "R1"}]}),
        ]

        with pytest.raises(_api.IncompletePageError, match="no total"):
            _api.fetch_reviews_modified_between(
                "passkey", 1, 2, tmp_path, mock.MagicMock()
            )

    def test_an_incomplete_page_is_still_a_runtime_error(self) -> None:
        """The incremental walk keeps failing on a short page."""
        assert issubclass(_api.IncompletePageError, RuntimeError)


class TestCatalogTotal:
    """Tests that a catalog page with no total stops the walk with an error."""

    @pytest.mark.parametrize("total", [None, "", "²"])
    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_scan_with_no_total_fails(
        self, mock_get: mock.MagicMock, total: Any
    ) -> None:
        """Without a total, the walk would stop after the first page."""
        mock_get.return_value = _response(
            {"TotalResults": total, "Results": [{"Id": "P1"}]}
        )

        with pytest.raises(_api.IncompletePageError, match="no total"):
            _api.scan_catalog("passkey", 1, 2, mock.MagicMock())


class TestRetries:
    """Tests for the responses that the client tries again."""

    @mock.patch("sharkninja.bazaarvoice._api.time.sleep")
    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_page_that_is_not_json_is_tried_again(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """An HTML error page can arrive with HTTP 200."""
        html = _response({})
        html.json.side_effect = ValueError("not JSON")
        mock_get.side_effect = [
            html,
            _response({"TotalResults": 0, "Results": []}),
        ]

        scan = _api.scan_catalog("passkey", 1, 2, mock.MagicMock())

        assert not scan.review_totals
        assert mock_get.call_count == 2

    @mock.patch("sharkninja.bazaarvoice._api.time.sleep")
    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_long_retry_after_is_capped(
        self, mock_get: mock.MagicMock, mock_sleep: mock.MagicMock
    ) -> None:
        """A large Retry-After cannot stall the run."""
        mock_get.side_effect = [
            _response({}, status=429, headers={"Retry-After": "3600"}),
            _response({"TotalResults": 0, "Results": []}),
        ]

        _api.scan_catalog("passkey", 1, 2, mock.MagicMock())

        # The rate limiter sleeps too, so check the retry's wait.
        assert mock_sleep.call_args_list[0] == mock.call(
            _constants.RATE_LIMIT_BACKOFF_CAP_SECONDS
        )


class TestErrorsHideThePasskey:
    """Tests that an API error never names the URL that holds the passkey."""

    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_an_http_error_names_the_endpoint_only(
        self, mock_get: mock.MagicMock
    ) -> None:
        """A 4xx status raises with the endpoint, not the request URL."""
        mock_get.return_value = _response({}, status=403)

        with pytest.raises(requests.HTTPError) as error:
            _api.scan_catalog("secret-key", 0, 1, mock.MagicMock())

        assert "secret-key" not in str(error.value)
        assert "status 403" in str(error.value)

    @mock.patch("sharkninja.bazaarvoice._api.time.sleep")
    @mock.patch("sharkninja.bazaarvoice._api.requests.get")
    def test_a_failed_connection_drops_its_cause(
        self, mock_get: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        """The cause of a connection error names the URL, so the run drops
        it."""
        mock_get.side_effect = requests.exceptions.ConnectionError(
            "Max retries exceeded with url: /data?passkey=secret-key"
        )

        with pytest.raises(RuntimeError) as error:
            _api.scan_catalog("secret-key", 0, 1, mock.MagicMock())

        assert error.value.__cause__ is None
        assert error.value.__suppress_context__
        assert "secret-key" not in str(error.value)


def _response(
    payload: dict[str, Any],
    status: int = 200,
    headers: Optional[dict[str, str]] = None,
) -> mock.MagicMock:
    """A mock requests.Response with the given JSON body."""
    response = mock.MagicMock()
    response.status_code = status
    response.json.return_value = payload
    response.headers = headers or {}
    return response


@pytest.fixture(autouse=True)
def _reset_rate_limiters() -> None:
    """Clears the per-key limiters so pacing never leaks between tests."""
    _api.RATE_LIMITERS.clear()


def _written(output_dir: pathlib.Path) -> list[list[dict[str, Any]]]:
    """The rows of each page file, one list per file, in file order."""
    return [
        json.loads(page.read_text(encoding="utf-8"))
        for page in sorted(output_dir.glob("*.json"))
    ]


def _review_page(
    total: int, ids: range, product_id: str = "AE1051C"
) -> mock.MagicMock:
    """One page of a product's reviews."""
    return _response(
        {
            "TotalResults": total,
            "Results": [{"Id": f"R{i}", "ProductId": product_id} for i in ids],
        }
    )
