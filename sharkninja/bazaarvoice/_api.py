"""Bazaarvoice Conversations API client.

The Conversations API has no bulk reviews endpoint. Any query against a display
with syndication enabled must carry a ProductId, AuthorId, CategoryAncestorId,
SubmissionId or Id EQ filter, so an extract walks the region's product catalog
and pulls each product's changed reviews in turn.
"""

import concurrent.futures
import dataclasses
import datetime
import itertools
import json
import logging
import pathlib
import threading
import time
from typing import Any, Callable, Optional, Sequence

import requests

from . import _constants

_Review = dict[str, Any]


class IncompletePageError(RuntimeError):
    """A page arrived empty before the reported total, or with no total."""


@dataclasses.dataclass(frozen=True)
class CatalogScan:
    """The review counts that one pass over a region's catalog returns."""

    # The page totals of every product, so the check needs no second catalog scan.
    review_totals: dict[str, int]
    # Only these products get an incremental fetch, which keeps the requests low.
    changed: list[str]
    # False when the catalog moved during the scan, so it can miss a product.
    is_stable: bool


@dataclasses.dataclass(frozen=True)
class WrittenReviews:
    """The rows that one fetch wrote to page files."""

    rows: int
    products: int


@dataclasses.dataclass(frozen=True)
class IncrementalFetch:
    """The catalog scan and the changed reviews of one window."""

    scan: CatalogScan
    written: WrittenReviews


class _RateLimiter:
    """Paces requests so a key's per-minute allotment is not exhausted."""

    def __init__(self, requests_per_minute: int) -> None:
        self._min_interval = 60.0 / requests_per_minute
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    def acquire(self) -> None:
        """Blocks until this caller's slot is due."""
        with self._lock:
            now = time.monotonic()
            wait = self._next_allowed - now
            if wait > 0:
                time.sleep(wait)
                now = self._next_allowed
            self._next_allowed = now + self._min_interval


# Keyed by passkey, because the API enforces its limit per key. Module-level
# so every thread walking one region's catalog shares the same pacing.
RATE_LIMITERS: dict[str, _RateLimiter] = {}
_LIMITER_LOCK = threading.Lock()


def epoch_window(
    start: datetime.datetime, end: datetime.datetime
) -> tuple[int, int]:
    """Converts a partition time window to the API's epoch-second bounds.

    The API's LastModificationTime filter compares against epoch SECONDS.
    Passing milliseconds is not rejected - it silently matches nothing - so the
    unit matters more than usual here.
    """
    return int(start.timestamp()), int(end.timestamp())


def fetch_reviews_modified_between(
    passkey: str,
    modified_from: int,
    modified_to: int,
    output_dir: pathlib.Path,
    logger: logging.Logger,
) -> IncrementalFetch:
    """The catalog scan, and the review pages that the run writes for each
    product with changes in the window."""
    scan = scan_catalog(passkey, modified_from, modified_to, logger)
    logger.info(
        "Fetching reviews for %d changed products in [%d, %d)",
        len(scan.changed),
        modified_from,
        modified_to,
    )
    window = (modified_from, modified_to)

    def _fetch(product_id: str) -> list[_Review]:
        reviews, _ = _fetch_reviews_for_product(
            passkey, product_id, window, logger
        )
        return reviews

    written = _write_reviews(scan.changed, _fetch, output_dir, logger, [])
    logger.info("Fetched %d changed reviews", written.rows)
    return IncrementalFetch(scan=scan, written=written)


def fetch_complete_reviews(
    passkey: str,
    product_ids: list[str],
    absent_ids: list[str],
    output_dir: pathlib.Path,
    logger: logging.Logger,
) -> WrittenReviews:
    """Every review on each product page, which the run then marks as
    checked. An absent product gets only a marker row."""
    logger.info(
        "Pulling every review for %d products, and marking %d products "
        "that left the catalog",
        len(product_ids),
        len(absent_ids),
    )

    def _fetch(product_id: str) -> list[_Review]:
        return _fetch_complete_product(passkey, product_id, logger)

    markers = [
        {
            _constants.RECONCILED_PRODUCT_KEY: product_id,
            _constants.ABSENT_PRODUCT_KEY: True,
        }
        for product_id in absent_ids
    ]
    written = _write_reviews(product_ids, _fetch, output_dir, logger, markers)
    skipped = len(product_ids) - written.products
    if skipped:
        logger.warning(
            "Skipped %d of %d products: their review lists were incomplete "
            "or changed during every pull. A check run pulls a page again "
            "while its count differs.",
            skipped,
            len(product_ids),
        )
    logger.info(
        "Pulled %d rows for %d products: their reviews and one marker row "
        "for each page",
        written.rows,
        written.products,
    )
    return written


def scan_catalog(
    passkey: str,
    modified_from: int,
    modified_to: int,
    logger: logging.Logger,
) -> CatalogScan:
    """Each product's review total, and the products changed in the window.
    ``Stats`` and ``FilteredStats`` return both counts in one pass."""
    review_totals: dict[str, int] = {}
    changed: list[str] = []
    totals_seen: set[int] = set()
    scanned = 0
    offset = 0
    while True:
        body = _get(
            _constants.PRODUCTS_ENDPOINT,
            {
                "apiversion": _constants.API_VERSION,
                "passkey": passkey,
                "Limit": _constants.PAGE_SIZE,
                "Offset": offset,
                "Stats": "Reviews",
                "FilteredStats": "Reviews",
                "Filter_Reviews": [
                    f"LastModificationTime:gte:{modified_from}",
                    f"LastModificationTime:lt:{modified_to}",
                ],
                "Sort": "Id:asc",
            },
            logger,
        )
        results = body.get("Results") or []
        catalog_size = _known_total(body, _constants.PRODUCTS_ENDPOINT)
        totals_seen.add(catalog_size)
        _check_page_not_empty(
            results, offset, catalog_size, _constants.PRODUCTS_ENDPOINT
        )
        scanned += len(results)
        for product in results:
            _record_product(product, review_totals, changed)
        offset += _constants.PAGE_SIZE
        if _is_last_page(offset, catalog_size):
            break
    if scanned < catalog_size:
        raise RuntimeError(
            f"Scanned only {scanned} of {catalog_size} products; the walk "
            "would miss every product after the gap"
        )
    # Offset paging can skip a product when the catalog changes mid-scan.
    # A repeated id shows that rows moved between pages.
    is_stable = len(totals_seen) == 1 and (
        scanned == len(review_totals) == catalog_size
    )
    if not is_stable:
        logger.warning(
            "The catalog changed during the scan (%d ids, totals %s)",
            len(review_totals),
            sorted(totals_seen),
        )
    logger.info(
        "Scanned %d products, %d changed in the window",
        scanned,
        len(changed),
    )
    return CatalogScan(
        review_totals=review_totals, changed=changed, is_stable=is_stable
    )


def fetch_product_ids(passkey: str, logger: logging.Logger) -> list[str]:
    """Every product id visible to the passkey's display."""
    product_ids: list[str] = []
    offset = 0
    while True:
        body = _get(
            _constants.PRODUCTS_ENDPOINT,
            {
                "apiversion": _constants.API_VERSION,
                "passkey": passkey,
                "Limit": _constants.PAGE_SIZE,
                "Offset": offset,
            },
            logger,
        )
        results = body.get("Results") or []
        total = _known_total(body, _constants.PRODUCTS_ENDPOINT)
        _check_page_not_empty(
            results, offset, total, _constants.PRODUCTS_ENDPOINT
        )
        product_ids.extend(
            str(product["Id"]) for product in results if product.get("Id")
        )
        offset += _constants.PAGE_SIZE
        if _is_last_page(offset, total):
            break
    logger.info("Catalog contains %d products", len(product_ids))
    return product_ids


def find_reviews_on_pages(
    passkey: str,
    rows: Sequence[_constants.ReviewKey],
    logger: logging.Logger,
) -> set[_constants.ReviewKey]:
    """The given rows that their page still shows. Each request asks one
    page for up to 100 review ids, with the filter of the page pull."""
    rows_by_page: dict[str, dict[str, list[_constants.ReviewKey]]] = {}
    for row in rows:
        rows_by_page.setdefault(row[2], {}).setdefault(row[0], []).append(row)
    lookups = [
        (page, {review_id: rows_by_id[review_id] for review_id in chunk})
        for page, rows_by_id in rows_by_page.items()
        for chunk in itertools.batched(rows_by_id, _constants.PAGE_SIZE)
    ]
    with concurrent.futures.ThreadPoolExecutor(
        max_workers=_constants.PRODUCT_FETCH_WORKERS
    ) as executor:
        shown: set[_constants.ReviewKey] = set()
        for rows_shown in executor.map(
            lambda lookup: _rows_shown(passkey, lookup[0], lookup[1], logger),
            lookups,
        ):
            shown |= rows_shown
    return shown


def _record_product(
    product: dict[str, Any],
    review_totals: dict[str, int],
    changed: list[str],
) -> None:
    """Adds one catalog product's review counts to the scan."""
    product_id = product.get("Id")
    if not product_id:
        return
    stats = product.get("ReviewStatistics") or {}
    review_totals[str(product_id)] = _count(stats.get("TotalReviewCount"))
    filtered_stats = product.get("FilteredReviewStatistics") or {}
    if filtered_stats.get("TotalReviewCount"):
        changed.append(str(product_id))


def _write_reviews(
    product_ids: list[str],
    fetch: Callable[[str], list[_Review]],
    output_dir: pathlib.Path,
    logger: logging.Logger,
    extra_rows: list[_Review],
) -> WrittenReviews:
    """The rows that the run writes to page files. A product's rows share
    one file, so a marker always loads with the reviews of its page."""
    output_dir.mkdir(parents=True, exist_ok=True)
    for stale_file in output_dir.glob("*.json"):
        stale_file.unlink()

    buffer: list[_Review] = list(extra_rows)
    file_index = 0
    rows = 0
    products = 0
    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=_constants.PRODUCT_FETCH_WORKERS
    )
    try:
        for batch in itertools.batched(
            product_ids, _constants.PRODUCT_FETCH_BATCH_SIZE
        ):
            # A generator, not a list, lets as_completed drop each future
            # after the loop reads it. The flush then frees its reviews.
            futures = (
                executor.submit(fetch, product_id) for product_id in batch
            )
            for future in concurrent.futures.as_completed(futures):
                product_rows = future.result()
                products += bool(product_rows)
                buffer.extend(product_rows)
                if len(buffer) >= _constants.REVIEWS_PER_FILE:
                    rows += len(buffer)
                    file_index = _flush(buffer, output_dir, file_index, logger)
    finally:
        # Cancels queued products so a failed walk stops promptly instead of
        # draining the rest of the catalog against the API.
        executor.shutdown(cancel_futures=True)

    if buffer:
        rows += len(buffer)
        _flush(buffer, output_dir, file_index, logger)
    return WrittenReviews(rows=rows, products=products)


def _rows_shown(
    passkey: str,
    page: str,
    rows_by_id: dict[str, list[_constants.ReviewKey]],
    logger: logging.Logger,
) -> set[_constants.ReviewKey]:
    """The given rows that one page shows. When the answer is incomplete,
    the run keeps every row, so a doubt never flags a review."""
    body = _get(
        _constants.REVIEWS_ENDPOINT,
        {
            "apiversion": _constants.API_VERSION,
            "passkey": passkey,
            "Limit": _constants.PAGE_SIZE,
            "Filter": [
                f"ProductId:eq:{page}",
                "Id:eq:" + ",".join(rows_by_id),
            ],
        },
        logger,
    )
    rows = [row for id_rows in rows_by_id.values() for row in id_rows]
    results = body.get("Results")
    if not isinstance(results, list) or not _is_complete(
        results, {_count(body.get("TotalResults"))}
    ):
        logger.warning(
            "Kept %d rows of page %s: the API answer was incomplete",
            len(rows),
            page,
        )
        return set(rows)
    # A row matches only on its full key, so a stale copy of a review under
    # an old product_id stays on the list.
    keys = {
        (str(review["Id"]), str(review["ProductId"])) for review in results
    }
    return {row for row in rows if row[:2] in keys}


def _fetch_complete_product(
    passkey: str, product_id: str, logger: logging.Logger
) -> list[_Review]:
    """Every review on one page and its marker, or nothing when the list
    kept changing. Without a marker, the run flags no row on the page."""
    for _ in range(_constants.COMPLETE_PULL_ATTEMPTS):
        try:
            reviews, totals = _fetch_reviews_for_product(
                passkey, product_id, None, logger
            )
        except IncompletePageError:
            continue
        if _is_complete(reviews, totals):
            return [*reviews, {_constants.RECONCILED_PRODUCT_KEY: product_id}]
    logger.warning(
        "Skipped product %s: its review list was incomplete or changed "
        "during %d pulls",
        product_id,
        _constants.COMPLETE_PULL_ATTEMPTS,
    )
    return []


def _is_complete(reviews: list[_Review], totals: set[int]) -> bool:
    """Whether a pull returned each review on the page exactly once.

    A total that changed between pages means rows moved between pages.
    """
    if len(totals) != 1:
        return False
    total = next(iter(totals))
    # The MERGE skips a row with no Id or ProductId, so its review would
    # look absent from the page.
    if not all(
        review.get("Id") and review.get("ProductId") for review in reviews
    ):
        return False
    review_ids = {review["Id"] for review in reviews}
    return len(reviews) == total and len(review_ids) == total


def _fetch_reviews_for_product(
    passkey: str,
    product_id: str,
    window: tuple[int, int] | None,
    logger: logging.Logger,
) -> tuple[list[_Review], set[int]]:
    """One product's reviews and the totals its pages reported. No window
    means every review. Each review keeps the queried product id."""
    filters = [f"ProductId:eq:{product_id}"]
    if window is not None:
        filters += [
            f"LastModificationTime:gte:{window[0]}",
            f"LastModificationTime:lt:{window[1]}",
        ]
    reviews: list[_Review] = []
    totals: set[int] = set()
    offset = 0
    while True:
        body = _get(
            _constants.REVIEWS_ENDPOINT,
            {
                "apiversion": _constants.API_VERSION,
                "passkey": passkey,
                "Limit": _constants.PAGE_SIZE,
                "Offset": offset,
                "Filter": filters,
                "Sort": (
                    "LastModificationTime:asc,Id:asc"
                    if window is not None
                    else "Id:asc"
                ),
            },
            logger,
        )
        results = body.get("Results")
        total = _count(body.get("TotalResults"))
        if total == _constants.UNKNOWN_COUNT or not isinstance(results, list):
            # Without a total or a result list, the walk cannot know where
            # the reviews end.
            raise IncompletePageError(
                f"The API sent no total or no review list for {product_id}"
            )
        totals.add(total)
        _check_page_not_empty(
            results, offset, total, _constants.REVIEWS_ENDPOINT
        )
        for review in results:
            review["_ReferenceProductId"] = product_id
        reviews.extend(results)
        offset += _constants.PAGE_SIZE
        if _is_last_page(offset, total):
            break
    return reviews, totals


def _count(value: Any) -> int:
    """The count that the API sent, or UNKNOWN_COUNT when it sent no number."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    # isascii: str.isdigit accepts digits such as '²' that int() rejects.
    if isinstance(value, str) and value.isascii() and value.isdigit():
        return int(value)
    return _constants.UNKNOWN_COUNT


def _known_total(body: dict[str, Any], endpoint: str) -> int:
    """The total of a catalog page. Without it, the walk would stop after
    the first page and miss every product after it."""
    total = _count(body.get("TotalResults"))
    if total == _constants.UNKNOWN_COUNT:
        raise IncompletePageError(f"{endpoint} sent no total")
    return total


def _is_last_page(next_offset: int, total: int) -> bool:
    """Whether pagination has reached the end of the result set.

    Both walks sort on a unique key. Paging by offset over a non-unique order
    lets rows shift between pages, so a record is served twice or skipped
    entirely, and a run reports success while short of the data.

    The API rejects an Offset *above* MAX_OFFSET, so the page at exactly
    MAX_OFFSET is still legal and must be requested.
    """
    return next_offset >= total or next_offset > _constants.MAX_OFFSET


def _check_page_not_empty(
    results: list[dict[str, Any]], offset: int, total: int, url: str
) -> None:
    """Raises when a page is empty before the reported total is reached.

    Treating an empty page as the end of the data silently truncates the walk
    and drops every record after it. Failing is the lesser harm: the partition
    is idempotent and can simply be re-run.
    """
    if results or offset >= min(total, _constants.MAX_OFFSET):
        return
    raise IncompletePageError(
        f"Bazaarvoice returned an empty page at offset {offset} of {total} "
        f"results, which would silently truncate the walk: {url}"
    )


def _flush(
    rows: list[dict[str, Any]],
    output_dir: pathlib.Path,
    file_index: int,
    logger: logging.Logger,
) -> int:
    """Writes the buffered rows to a numbered page file and clears the buffer."""
    file_path = output_dir / f"reviews_{file_index:05d}.json"
    file_path.write_text(
        json.dumps(rows, ensure_ascii=False), encoding="utf-8"
    )
    logger.info("Wrote %s with %d reviews", file_path.name, len(rows))
    rows.clear()
    return file_index + 1


def _get(
    url: str, params: dict[str, Any], logger: logging.Logger
) -> dict[str, Any]:
    """Performs one API call and returns the decoded body.

    Retries three separate failure modes: a dropped or timed-out connection,
    a 429/5xx status, and the rate-limit response, which the API returns as an
    HTTP 200 rather than a 429. A backfill makes tens of thousands of requests,
    so a transient connection break is expected rather than exceptional and
    must not fail the whole run.
    """
    limiter = _limiter_for(str(params["passkey"]))
    last_reason = "no attempt made"
    for attempt in range(_constants.MAX_RETRIES):
        limiter.acquire()
        try:
            response = requests.get(
                url, params=params, timeout=_constants.REQUEST_TIMEOUT_SECONDS
            )
        except requests.exceptions.RequestException as error:
            last_reason = type(error).__name__
            _sleep_before_retry(None, attempt, url, logger, last_reason)
            continue
        if response.status_code == 429 or response.status_code >= 500:
            last_reason = f"status {response.status_code}"
            _sleep_before_retry(response, attempt, url, logger, last_reason)
            continue
        if response.status_code >= 400:
            # raise_for_status names the full URL, which holds the passkey.
            raise requests.HTTPError(
                f"Bazaarvoice API returned status {response.status_code}: {url}",
                response=response,
            )
        try:
            body: dict[str, Any] = response.json()
        except ValueError:
            # An HTML error page can arrive with HTTP 200.
            last_reason = "response was not JSON"
            _sleep_before_retry(response, attempt, url, logger, last_reason)
            continue
        if _is_rate_limited(response, body):
            last_reason = "rate limited"
            _sleep_before_retry(response, attempt, url, logger, last_reason)
            continue
        _raise_for_api_errors(body, url)
        return body
    raise RuntimeError(
        f"Bazaarvoice API failed after {_constants.MAX_RETRIES} attempts "
        f"({last_reason}): {url}"
        # The cause can name the full URL, which holds the passkey.
    ) from None


def _limiter_for(passkey: str) -> "_RateLimiter":
    """The shared limiter for one passkey.

    Rate limiting is enforced per API key, so the limiter is keyed the same way
    and shared by every thread walking that region's catalog.
    """
    with _LIMITER_LOCK:
        limiter = RATE_LIMITERS.get(passkey)
        if limiter is None:
            limiter = _RateLimiter(_constants.MAX_REQUESTS_PER_MINUTE)
            RATE_LIMITERS[passkey] = limiter
        return limiter


def _is_rate_limited(
    response: requests.Response, body: dict[str, Any]
) -> bool:
    """Whether the API is signalling that the key's allotment is exhausted.

    The documented signal is an ``X-Bazaarvoice-Error-Detail`` header on an
    otherwise successful 200; the body carries a matching error.
    """
    if response.headers.get("X-Bazaarvoice-Error-Detail"):
        return True
    if not body.get("HasErrors"):
        return False
    for error in body.get("Errors") or []:
        text = f"{error.get('Code', '')} {error.get('Message', '')}".lower()
        if "limit" in text or "try again later" in text:
            return True
    return False


def _sleep_before_retry(
    response: Optional[requests.Response],
    attempt: int,
    url: str,
    logger: logging.Logger,
    reason: str,
) -> None:
    """Waits before the next attempt, honoring Retry-After when present.

    ``response`` is None when the connection failed before one arrived.
    """
    retry_after = (
        response.headers.get("Retry-After", "") if response is not None else ""
    )
    wait = min(
        int(retry_after) if retry_after.isdigit() else 2**attempt,
        _constants.RATE_LIMIT_BACKOFF_CAP_SECONDS,
    )
    # Log the endpoint constant, never response.url - the passkey is a query
    # parameter and would be captured in the run logs.
    logger.warning("Retrying %s in %ss (%s)", url, wait, reason)
    time.sleep(wait)


def _raise_for_api_errors(body: dict[str, Any], url: str) -> None:
    """Raises when the API reports an error inside an HTTP 200 body."""
    if not body.get("HasErrors"):
        return
    messages = "; ".join(
        str(error.get("Message")) for error in body.get("Errors") or []
    )
    raise RuntimeError(f"Bazaarvoice API error from {url}: {messages}")
