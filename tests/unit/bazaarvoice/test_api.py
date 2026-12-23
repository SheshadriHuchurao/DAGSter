"""Unit tests for the Bazaarvoice Conversations API client.

The API has two traps this suite pins down:

- `LastModificationTime` compares against epoch SECONDS. Milliseconds are not
  rejected, they silently match nothing, so a unit slip would look like "no new
  reviews" forever rather than like a failure.
- Errors arrive inside HTTP 200 bodies under `HasErrors`, so status alone is
  not a sufficient success check.
"""

import datetime
import json
import pathlib
from typing import Any, Optional
from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.bazaarvoice import _api, _constants


def _response(
    payload: dict[str, Any],
    status: int = 200,
    headers: Optional[dict[str, str]] = None,
) -> MagicMock:
    """Builds a mock requests.Response with the given JSON body."""
    response = MagicMock()
    response.status_code = status
    response.json.return_value = payload
    response.headers = headers or {}
    return response


@pytest.fixture(autouse=True)
def _reset_rate_limiters() -> None:
    """Clears the per-key limiters so pacing never leaks between tests."""
    _api.RATE_LIMITERS.clear()


class TestEpochWindow:
    """Tests for the partition-window to epoch-second conversion."""

    def test_returns_epoch_seconds_not_milliseconds(self) -> None:
        """The bounds are epoch seconds, matching what the API expects."""
        start, end = _api.epoch_window(
            datetime.datetime(2026, 9, 1, tzinfo=datetime.timezone.utc),
            datetime.datetime(2026, 9, 2, tzinfo=datetime.timezone.utc),
        )

        assert (start, end) == (1788220800, 1788307200)

    def test_spans_a_multi_year_backfill_window(self) -> None:
        """A single-run backfill hands over one window covering the range."""
        start, end = _api.epoch_window(
            datetime.datetime(2019, 1, 1, tzinfo=datetime.timezone.utc),
            datetime.datetime(2026, 9, 1, tzinfo=datetime.timezone.utc),
        )

        assert end - start > 7 * 365 * 86400


class TestApiErrorBodies:
    """Tests for the HTTP-200-with-errors case."""

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_raises_when_body_reports_errors(
        self, mock_get: MagicMock
    ) -> None:
        """An error inside a 200 body is surfaced as an exception."""
        mock_get.return_value = _response(
            {
                "HasErrors": True,
                "Errors": [{"Message": "The passKey provided is invalid."}],
            }
        )

        with pytest.raises(RuntimeError, match="passKey provided is invalid"):
            _api.fetch_product_ids("passkey", MagicMock())

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_does_not_raise_on_clean_body(self, mock_get: MagicMock) -> None:
        """A body without HasErrors passes through."""
        mock_get.return_value = _response(
            {"HasErrors": False, "TotalResults": 0, "Results": []}
        )

        assert not _api.fetch_product_ids("passkey", MagicMock())


class TestFetchProductIds:
    """Tests for catalog pagination."""

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_paginates_until_total_reached(self, mock_get: MagicMock) -> None:
        """Pages through the catalog and returns every product id."""
        mock_get.side_effect = [
            _response(
                {
                    "TotalResults": 150,
                    "Results": [{"Id": f"P{i}"} for i in range(100)],
                }
            ),
            _response(
                {
                    "TotalResults": 150,
                    "Results": [{"Id": f"P{i}"} for i in range(100, 150)],
                }
            ),
        ]

        product_ids = _api.fetch_product_ids("passkey", MagicMock())

        assert len(product_ids) == 150
        assert product_ids[0] == "P0"
        assert mock_get.call_count == 2

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_empty_page_with_results_pending_raises(
        self, mock_get: MagicMock
    ) -> None:
        """An empty page while the total says otherwise is a truncated walk.

        This previously ended pagination quietly, which is how the first EU
        backfill lost products.
        """
        mock_get.return_value = _response(
            {"TotalResults": 5000, "Results": []}
        )

        with pytest.raises(RuntimeError, match="empty page at offset 0"):
            _api.fetch_product_ids("passkey", MagicMock())


class TestRateLimitHandling:
    """Tests for rate-limit handling, driven through the public API."""

    @patch("sharkninja.bazaarvoice._api.time.sleep")
    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_retries_on_429_and_honors_retry_after(
        self, mock_get: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """A 429 is retried after the interval the API asks for."""
        mock_get.side_effect = [
            _response({}, status=429, headers={"Retry-After": "7"}),
            _response({"TotalResults": 0, "Results": []}),
        ]

        _api.fetch_product_ids("passkey", MagicMock())

        waits = [call.args[0] for call in mock_sleep.call_args_list]
        assert 7 in waits

    @patch("sharkninja.bazaarvoice._api.time.sleep")
    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_retries_rate_limit_returned_as_http_200(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """The API signals rate limiting with a 200, not a 429.

        Treating that body as a hard error is what failed the first CA run, so
        it has to be retried rather than raised.
        """
        mock_get.side_effect = [
            _response(
                {
                    "HasErrors": True,
                    "Errors": [{"Message": "Rate limit exceeded"}],
                },
                headers={
                    "X-Bazaarvoice-Error-Detail": "Account Over Rate Limit"
                },
            ),
            _response({"TotalResults": 0, "Results": []}),
        ]

        assert not _api.fetch_product_ids("passkey", MagicMock())
        assert mock_get.call_count == 2

    @patch("sharkninja.bazaarvoice._api.time.sleep")
    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_gives_up_after_max_retries(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Persistent rate limiting fails the run rather than looping."""
        mock_get.return_value = _response(
            {"HasErrors": True, "Errors": [{"Message": "Rate limit exceeded"}]}
        )

        with pytest.raises(RuntimeError, match="rate limited"):
            _api.fetch_product_ids("passkey", MagicMock())

        assert mock_get.call_count == _constants.MAX_RETRIES

    def test_paces_below_the_key_allotment(self) -> None:
        """Pacing stays under the 3000 QPM the keys actually report.

        These are display keys the storefronts share, so the pipeline leaves
        headroom rather than consuming the whole allotment.
        """
        assert _constants.MAX_REQUESTS_PER_MINUTE < 3000

    @patch("sharkninja.bazaarvoice._api.time.sleep")
    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_never_logs_the_passkey(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Retry warnings log the endpoint, never the credential-bearing URL."""
        secret = "super-secret-passkey"
        mock_get.side_effect = [
            _response({}, status=500),
            _response({"TotalResults": 0, "Results": []}),
        ]
        logger = MagicMock()

        _api.fetch_product_ids(secret, logger)

        logged = " ".join(str(call) for call in logger.warning.call_args_list)
        assert secret not in logged


class TestFetchReviewsModifiedBetween:
    """Tests for the end-to-end product walk."""

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_writes_reviews_and_clears_stale_files(
        self, mock_get: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """Stale pages are removed and fetched reviews are written to disk."""
        stale = tmp_path / "reviews_00000.json"
        stale.write_text("[]", encoding="utf-8")

        def _route(url: str, **_: Any) -> MagicMock:
            if url == _constants.PRODUCTS_ENDPOINT:
                return _response(
                    {
                        "TotalResults": 1,
                        "Results": [
                            {
                                "Id": "FS301",
                                "FilteredReviewStatistics": {
                                    "TotalReviewCount": 1
                                },
                            }
                        ],
                    }
                )
            return _response(
                {"TotalResults": 1, "Results": [{"Id": "R1", "Rating": 5}]}
            )

        mock_get.side_effect = _route

        _api.fetch_reviews_modified_between(
            passkey="passkey",
            modified_from=1788220800,
            modified_to=1788307200,
            output_dir=tmp_path,
            logger=MagicMock(),
        )

        pages = sorted(tmp_path.glob("*.json"))
        assert len(pages) == 1
        rows = json.loads(pages[0].read_text(encoding="utf-8"))
        assert rows == [
            {"Id": "R1", "Rating": 5, "_ReferenceProductId": "FS301"}
        ]

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_sends_bounded_epoch_second_filters(
        self, mock_get: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """Review requests carry both window bounds as epoch seconds."""

        def _route(url: str, **kwargs: Any) -> MagicMock:
            if url == _constants.PRODUCTS_ENDPOINT:
                return _response(
                    {
                        "TotalResults": 1,
                        "Results": [
                            {
                                "Id": "FS301",
                                "FilteredReviewStatistics": {
                                    "TotalReviewCount": 1
                                },
                            }
                        ],
                    }
                )
            filters = kwargs["params"]["Filter"]
            assert "LastModificationTime:gte:1788220800" in filters
            assert "LastModificationTime:lt:1788307200" in filters
            assert "ProductId:eq:FS301" in filters
            return _response({"TotalResults": 0, "Results": []})

        mock_get.side_effect = _route

        _api.fetch_reviews_modified_between(
            passkey="passkey",
            modified_from=1788220800,
            modified_to=1788307200,
            output_dir=tmp_path,
            logger=MagicMock(),
        )

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_both_walks_page_over_a_unique_order(
        self, mock_get: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """Offset paging needs a total order or it drops and repeats rows."""
        sorts: dict[str, str] = {}

        def _route(url: str, **kwargs: Any) -> MagicMock:
            sorts[url] = kwargs["params"]["Sort"]
            if url == _constants.PRODUCTS_ENDPOINT:
                return _response(
                    {
                        "TotalResults": 1,
                        "Results": [
                            {
                                "Id": "FS301",
                                "FilteredReviewStatistics": {
                                    "TotalReviewCount": 1
                                },
                            }
                        ],
                    }
                )
            return _response({"TotalResults": 0, "Results": []})

        mock_get.side_effect = _route

        _api.fetch_reviews_modified_between(
            passkey="passkey",
            modified_from=1788220800,
            modified_to=1788307200,
            output_dir=tmp_path,
            logger=MagicMock(),
        )

        assert sorts[_constants.PRODUCTS_ENDPOINT] == "Id:asc"
        assert (
            sorts[_constants.REVIEWS_ENDPOINT]
            == "LastModificationTime:asc,Id:asc"
        )

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_raises_on_api_error_body(
        self, mock_get: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """A 200 response carrying HasErrors fails the asset."""
        mock_get.return_value = _response(
            {
                "HasErrors": True,
                "Errors": [{"Message": "You are not authorized."}],
            }
        )

        with pytest.raises(RuntimeError, match="not authorized"):
            _api.fetch_reviews_modified_between(
                passkey="passkey",
                modified_from=1788220800,
                modified_to=1788307200,
                output_dir=tmp_path,
                logger=MagicMock(),
            )


class TestReferenceProductId:
    """Tests that a review records the product it was queried for.

    The API rolls syndicated and family reviews into a product's response, so
    the payload's own ProductId is not enough to reconstruct the set of reviews
    a product page displays.
    """

    @staticmethod
    def _changed_product(product_id: str) -> MagicMock:
        """A catalog page holding one product with reviews in the window."""
        return _response(
            {
                "TotalResults": 1,
                "Results": [
                    {
                        "Id": product_id,
                        "FilteredReviewStatistics": {"TotalReviewCount": 1},
                    }
                ],
            }
        )

    @staticmethod
    def _written_rows(output_dir: pathlib.Path) -> list[dict[str, Any]]:
        """Every review across the page files, in file order."""
        rows: list[dict[str, Any]] = []
        for page in sorted(output_dir.glob("*.json")):
            rows.extend(json.loads(page.read_text(encoding="utf-8")))
        return rows

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_stamps_the_queried_id_not_the_payload_id(
        self, mock_get: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """The stamp is the id asked for, whatever the review names itself."""

        def _route(url: str, **_: Any) -> MagicMock:
            if url == _constants.PRODUCTS_ENDPOINT:
                return self._changed_product("K32012")
            return _response(
                {
                    "TotalResults": 2,
                    "Results": [
                        {"Id": "R1", "ProductId": "K32017"},
                        {"Id": "R2", "ProductId": "K32014"},
                    ],
                }
            )

        mock_get.side_effect = _route

        _api.fetch_reviews_modified_between(
            passkey="passkey",
            modified_from=1788220800,
            modified_to=1788307200,
            output_dir=tmp_path,
            logger=MagicMock(),
        )

        rows = self._written_rows(tmp_path)
        assert [row["_ReferenceProductId"] for row in rows] == [
            "K32012",
            "K32012",
        ]
        assert [row["ProductId"] for row in rows] == ["K32017", "K32014"]

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_stamps_every_page_of_a_paginated_product(
        self, mock_get: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        """Reviews beyond the first page carry the stamp too."""
        mock_get.side_effect = [
            self._changed_product("K32012"),
            _response(
                {
                    "TotalResults": 150,
                    "Results": [
                        {"Id": f"R{i}", "ProductId": "K32017"}
                        for i in range(100)
                    ],
                }
            ),
            _response(
                {
                    "TotalResults": 150,
                    "Results": [
                        {"Id": f"R{i}", "ProductId": "K32014"}
                        for i in range(100, 150)
                    ],
                }
            ),
        ]

        _api.fetch_reviews_modified_between(
            passkey="passkey",
            modified_from=1788220800,
            modified_to=1788307200,
            output_dir=tmp_path,
            logger=MagicMock(),
        )

        rows = self._written_rows(tmp_path)
        assert len(rows) == 150
        assert all(row["_ReferenceProductId"] == "K32012" for row in rows)


class TestOffsetCeiling:
    """Tests for the documented Offset ceiling."""

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_requests_the_page_at_the_maximum_legal_offset(
        self, mock_get: MagicMock
    ) -> None:
        """The API rejects Offset above the ceiling, so the ceiling is legal."""
        mock_get.return_value = _response(
            {
                "TotalResults": 10_000,
                "Results": [{"Id": f"P{i}"} for i in range(100)],
            }
        )

        with patch.object(_constants, "MAX_OFFSET", 200):
            _api.fetch_product_ids("passkey", MagicMock())

        offsets = [
            call.kwargs["params"]["Offset"] for call in mock_get.call_args_list
        ]
        assert offsets == [0, 100, 200]


class TestChangeDetection:
    """Tests for narrowing the walk to products that actually changed.

    Querying reviews for every product in the catalog is ~29k requests a day
    against a key the storefronts share. Scanning the catalog with
    FilteredStats first cuts that to a few hundred.
    """

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_returns_only_products_with_changes(
        self, mock_get: MagicMock
    ) -> None:
        """Products with no reviews in the window are skipped."""
        mock_get.return_value = _response(
            {
                "TotalResults": 3,
                "Results": [
                    {
                        "Id": "CHANGED",
                        "FilteredReviewStatistics": {"TotalReviewCount": 4},
                    },
                    {
                        "Id": "UNCHANGED",
                        "FilteredReviewStatistics": {"TotalReviewCount": 0},
                    },
                    {"Id": "NO_STATS"},
                ],
            }
        )

        scan = _api.scan_catalog(
            "passkey", 1788220800, 1788307200, MagicMock()
        )

        assert scan.changed == ["CHANGED"]

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_scan_carries_a_bounded_window(self, mock_get: MagicMock) -> None:
        """The scan bounds both ends, so replaying an old partition is exact."""
        mock_get.return_value = _response({"TotalResults": 0, "Results": []})

        _api.scan_catalog("passkey", 1788220800, 1788307200, MagicMock())

        params = mock_get.call_args.kwargs["params"]
        assert params["FilteredStats"] == "Reviews"
        assert params["Filter_Reviews"] == [
            "LastModificationTime:gte:1788220800",
            "LastModificationTime:lt:1788307200",
        ]

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_no_review_requests_when_nothing_changed(
        self,
        mock_get: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        """A quiet day costs only the catalog scan."""
        mock_get.return_value = _response({"TotalResults": 0, "Results": []})

        _api.fetch_reviews_modified_between(
            passkey="passkey",
            modified_from=1788220800,
            modified_to=1788307200,
            output_dir=tmp_path / "quiet",
            logger=MagicMock(),
        )

        called = [c.args[0] for c in mock_get.call_args_list]
        assert _constants.REVIEWS_ENDPOINT not in called


class TestTransportFailures:
    """Tests for dropped connections mid-request.

    A backfill makes tens of thousands of requests, so a connection break is
    expected rather than exceptional. Letting it propagate would discard the
    whole run's work.
    """

    @patch("sharkninja.bazaarvoice._api.time.sleep")
    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_retries_a_broken_connection(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """A ChunkedEncodingError is retried, not raised."""
        mock_get.side_effect = [
            requests.exceptions.ChunkedEncodingError("Connection broken"),
            _response({"TotalResults": 0, "Results": []}),
        ]

        assert not _api.fetch_product_ids("passkey", MagicMock())
        assert mock_get.call_count == 2

    @patch("sharkninja.bazaarvoice._api.time.sleep")
    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_retries_a_timeout(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Timeouts are retried on the same path as other transport errors."""
        mock_get.side_effect = [
            requests.exceptions.ConnectTimeout("timed out"),
            _response({"TotalResults": 0, "Results": []}),
        ]

        assert not _api.fetch_product_ids("passkey", MagicMock())

    @patch("sharkninja.bazaarvoice._api.time.sleep")
    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_gives_up_after_max_retries(
        self, mock_get: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """A broken connection fails with its error type. The run drops the
        cause, as the cause names the URL with the passkey."""
        mock_get.side_effect = requests.exceptions.ConnectionError("refused")

        with pytest.raises(RuntimeError, match="ConnectionError") as excinfo:
            _api.fetch_product_ids("passkey", MagicMock())

        assert excinfo.value.__cause__ is None
        assert mock_get.call_count == _constants.MAX_RETRIES


class TestSilentTruncation:
    """Tests that an empty page fails instead of silently ending the walk.

    Treating an empty page as end-of-data drops every record after it. That is
    how the first EU backfill lost roughly a third of its reviews: products
    after the gap were never queried, so their reviews only arrived when a
    family sibling happened to be fetched.
    """

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_empty_page_mid_catalog_raises(self, mock_get: MagicMock) -> None:
        """A gap before the reported total fails rather than truncating."""
        mock_get.side_effect = [
            _response(
                {
                    "TotalResults": 500,
                    "Results": [{"Id": f"P{i}"} for i in range(100)],
                }
            ),
            _response({"TotalResults": 500, "Results": []}),
        ]

        with pytest.raises(RuntimeError, match="empty page at offset 100"):
            _api.fetch_product_ids("passkey", MagicMock())

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_empty_first_page_is_fine_when_total_is_zero(
        self, mock_get: MagicMock
    ) -> None:
        """A genuinely empty result set is not an error."""
        mock_get.return_value = _response({"TotalResults": 0, "Results": []})

        assert not _api.fetch_product_ids("passkey", MagicMock())

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_scan_must_cover_the_whole_catalog(
        self, mock_get: MagicMock
    ) -> None:
        """A short scan fails; every product after a gap would be skipped."""
        mock_get.return_value = _response(
            {
                "TotalResults": 100,
                "Results": [
                    {
                        "Id": "P1",
                        "FilteredReviewStatistics": {"TotalReviewCount": 1},
                    }
                ],
            }
        )

        with pytest.raises(RuntimeError, match="Scanned only 1 of 100"):
            _api.scan_catalog("passkey", 1788220800, 1788307200, MagicMock())

    @patch("sharkninja.bazaarvoice._api.requests.get")
    def test_reviews_pagination_also_guarded(
        self, mock_get: MagicMock
    ) -> None:
        """The per-product review walk has the same guard as the catalog."""
        mock_get.side_effect = [
            _response(
                {
                    "TotalResults": 1,
                    "Results": [
                        {
                            "Id": "FS301UK",
                            "FilteredReviewStatistics": {
                                "TotalReviewCount": 400
                            },
                        }
                    ],
                }
            ),
            _response(
                {
                    "TotalResults": 400,
                    "Results": [{"Id": f"R{i}"} for i in range(100)],
                }
            ),
            _response({"TotalResults": 400, "Results": []}),
        ]

        with pytest.raises(RuntimeError, match="empty page at offset 100"):
            _api.fetch_reviews_modified_between(
                passkey="passkey",
                modified_from=1788220800,
                modified_to=1788307200,
                output_dir=pathlib.Path("/tmp/bv_guard_test"),
                logger=MagicMock(),
            )
