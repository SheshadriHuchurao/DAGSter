"""Choice of the product pages that a run checks in full."""

import collections
import dataclasses
import math

from . import _api, _constants


@dataclasses.dataclass(frozen=True)
class Selection:
    """The pages that a run pulls in full, and the products that left the
    catalog."""

    to_pull: list[str]
    absent: list[str]
    mismatched: int
    # Catalog ids that differ only in case. The run cannot match them to
    # their pages, so it checks neither of them.
    ambiguous: list[str]


def select_products_to_reconcile(
    scan: _api.CatalogScan, page_counts: dict[str, int], full: bool
) -> Selection:
    """The pages whose rows differ from the API, or every page for a full
    check. Absent products count only when the scan was stable."""
    if not scan.review_totals:
        raise RuntimeError("The catalog scan returned no product to check")
    pages = collections.Counter(
        product_id.upper() for product_id in scan.review_totals
    )
    totals = {
        product_id: total
        for product_id, total in scan.review_totals.items()
        if pages[product_id.upper()] == 1
    }
    mismatched = [
        product_id
        for product_id, total in totals.items()
        if page_counts.get(product_id.upper(), 0) != total
    ]
    to_pull = (
        [
            product_id
            for product_id, total in totals.items()
            if total or page_counts.get(product_id.upper(), 0)
        ]
        if full
        else mismatched
    )
    absent = (
        sorted(page for page in page_counts if page not in pages)
        if scan.is_stable
        else []
    )
    return Selection(
        to_pull=to_pull,
        absent=absent,
        mismatched=len(mismatched),
        ambiguous=sorted(set(scan.review_totals) - set(totals)),
    )


def default_flag_cap(page_counts: dict[str, int]) -> int:
    """The most rows that a run may flag when its config sets no cap."""
    share = math.floor(
        _constants.MAX_FLAGGED_FRACTION * sum(page_counts.values())
    )
    return max(_constants.MIN_FLAGGED_ROWS_CAP, share)
