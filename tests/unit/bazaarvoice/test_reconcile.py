"""Unit tests for the choice of pages that a run checks in full."""

import pytest

from sharkninja.bazaarvoice import _api, _constants, _reconcile


class TestSelectProductsToReconcile:
    """Tests for the pages that a check pulls in full."""

    def test_a_page_whose_count_differs_is_pulled(self) -> None:
        """Late reviews raise the API count. Removals lower it."""
        selection = _reconcile.select_products_to_reconcile(
            _scan({"AE1051C": 448, "HD430": 7, "SAME": 3}),
            {"AE1051C": 345, "HD430": 9, "SAME": 3},
            full=False,
        )

        assert sorted(selection.to_pull) == ["AE1051C", "HD430"]
        assert selection.mismatched == 2

    def test_counts_are_matched_without_case(self) -> None:
        """The table keeps the case of the id. The counts use upper case."""
        selection = _reconcile.select_products_to_reconcile(
            _scan({"1501lx6000": 3}), {"1501LX6000": 3}, full=False
        )

        assert not selection.to_pull

    def test_a_page_that_was_never_loaded_is_pulled(self) -> None:
        """A product that joined a family has old reviews to load."""
        selection = _reconcile.select_products_to_reconcile(
            _scan({"HD445TLCCO": 2187}), {}, full=False
        )

        assert selection.to_pull == ["HD445TLCCO"]

    @pytest.mark.parametrize("full", [False, True])
    def test_a_page_with_an_unknown_total_is_pulled(self, full: bool) -> None:
        """The API sent no count, so only a full pull can show the page."""
        selection = _reconcile.select_products_to_reconcile(
            _scan({"A": _constants.UNKNOWN_COUNT}), {}, full=full
        )

        assert selection.to_pull == ["A"]

    def test_full_pulls_every_page_with_reviews_or_rows(self) -> None:
        """A page with no reviews and no rows has nothing to check."""
        selection = _reconcile.select_products_to_reconcile(
            _scan({"A": 2, "B": 0, "C": 0}),
            {"A": 2, "C": 4},
            full=True,
        )

        assert selection.to_pull == ["A", "C"]

    def test_absent_products_need_a_stable_scan(self) -> None:
        """A moving scan can skip a product that the site still shows."""
        counts = {"A": 2, "GONE": 5}

        stable = _reconcile.select_products_to_reconcile(
            _scan({"A": 2}), counts, full=False
        )
        moving = _reconcile.select_products_to_reconcile(
            _scan({"A": 2}, stable=False), counts, full=False
        )

        assert stable.absent == ["GONE"]
        assert not moving.absent

    def test_an_empty_catalog_is_an_error(self) -> None:
        """An empty scan would mark every page as gone."""
        with pytest.raises(RuntimeError, match="no product"):
            _reconcile.select_products_to_reconcile(_scan({}), {"A": 1}, False)

    def test_ids_that_differ_only_in_case_are_skipped(self) -> None:
        """The run cannot match these ids to their pages, so it checks neither."""
        selection = _reconcile.select_products_to_reconcile(
            _scan({"ab1": 1, "AB1": 2, "C": 5}), {"AB1": 9}, full=True
        )

        assert selection.to_pull == ["C"]
        assert selection.ambiguous == ["AB1", "ab1"]
        assert not selection.absent


class TestDefaultFlagCap:
    """Tests for the cap when a run's config sets none."""

    def test_is_a_share_of_the_region(self) -> None:
        """The cap is five percent of the rows that have no removal flag."""
        assert _reconcile.default_flag_cap({"A": 9000, "B": 999}) == 499

    def test_a_small_table_keeps_a_floor(self) -> None:
        """A dev copy or a small region can still flag up to 100 rows."""
        assert (
            _reconcile.default_flag_cap({"A": 20})
            == _constants.MIN_FLAGGED_ROWS_CAP
        )


def _scan(totals: dict[str, int], stable: bool = True) -> _api.CatalogScan:
    return _api.CatalogScan(review_totals=totals, changed=[], is_stable=stable)
