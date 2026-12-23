"""Nubimetrics API calls, one function per thing the pipeline needs.

Two endpoints exist: Categories lists what a token may reach, and
Sales-Listings carries the data. Everything here goes through _client so the
throttle and budget guards apply.
"""

import collections.abc
import concurrent.futures
import datetime
import logging
import queue
import threading
from typing import Any, NamedTuple, Optional

from sharkninja.common import timestamp_utils

from . import _client, _constants

# Both casings: the vendor's .NET stack defaults to PascalCase but sends
# camelCase, and a silent switch would yield no categories at all.
_CATEGORIES_KEYS: tuple[str, ...] = ("categories", "Categories")
_CATEGORY_ID_KEYS: tuple[str, ...] = ("categoryId", "CategoryId")
_CATEGORY_NAME_KEYS: tuple[str, ...] = ("categoryName", "CategoryName")
_ORIGINAL_NAME_KEYS: tuple[str, ...] = ("originalName", "OriginalName")
_PATH_FROM_ROOT_KEYS: tuple[str, ...] = ("pathFromRoot", "PathFromRoot")
# The listing id is part of the MERGE key, so a missed casing does not
# merely null a column: every row in a category-month would share a blank
# id and the dedup QUALIFY would collapse them to one surviving row.
_LISTING_ID_KEYS: tuple[str, ...] = ("id", "Id", "ID")
# How long a worker waits for queue room before re-checking the stop flag.
# Short enough that an abandoned run unwinds promptly, long enough not to
# spin: the queue drains in milliseconds under normal load.
_QUEUE_POLL_SECONDS = 0.1


class SiteRequest(NamedTuple):
    """Everything one site's calls need, fixed for the length of a run.

    Bundled rather than passed separately because every call in this module
    needs the same five values, and threading them individually put the
    fan-out functions over the argument limit.

    Attributes:
        site: Which market is being called.
        seller_id: The SharkNinja seller id for that market.
        headers: Auth headers, already resolved. Never logged.
        budget: The run's shared call and error-rate guard.
        logger: Where this run's progress goes.
    """

    site: _constants.SiteConfig
    seller_id: str
    headers: dict[str, str]
    budget: _client.RunBudget
    logger: logging.Logger

    def __repr__(self) -> str:
        """The market and its call counts, with the credentials withheld.

        Bundling the auth headers into one value makes them reachable from a
        single interpolation, so the default NamedTuple repr would put the
        X-Token in any log line that formatted a request. The seller id is
        account-identifying, so it is withheld too.
        """
        return (
            f"SiteRequest(site={self.site.site_id}, seller_id=<redacted>, "
            f"headers=<redacted>, budget={self.budget!r})"
        )


class CategoryDrift(NamedTuple):
    """How the live entitlement list compares with the purchased one.

    Attributes:
        missing: Purchased ids the token can no longer reach.
        unexpected: Ids the token reaches that were not in the config.
        live_count: How many categories the endpoint returned.
    """

    missing: tuple[str, ...]
    unexpected: tuple[str, ...]
    live_count: int

    @property
    def matches(self) -> bool:
        """Whether live and purchased agree exactly."""
        return not self.missing and not self.unexpected

    def summary(self) -> str:
        """A one-line description, for asset metadata and logs."""
        if self.matches:
            return f"{self.live_count} categories, matching config"
        parts = [f"{self.live_count} categories live"]
        if self.missing:
            parts.append(f"missing {', '.join(self.missing)}")
        if self.unexpected:
            parts.append(f"unexpected {', '.join(self.unexpected)}")
        return "; ".join(parts)


def month_start(any_date: str) -> str:
    """The first day of the month a date falls in.

    The endpoint ignores the day component and always aggregates by month, so
    every call is normalized to day one. That keeps the value stored in
    report_month identical whichever day of the month a run happens on.
    """
    parsed = datetime.date.fromisoformat(any_date)
    return parsed.replace(day=1).strftime(_constants.DATE_FORMAT)


def months_to_fetch(today: Optional[datetime.date] = None) -> tuple[str, ...]:
    """The months one run covers, newest first.

    The month ``today`` falls in, plus the month ``LOOKBACK_DAYS`` earlier if
    that lands in a different one - so the first days of a month give the
    previous month one more pass, after which the vendor has finalized it and
    it never changes again.

    Derived from the date, not from a day-of-month cutoff: the same arithmetic
    that finds the month boundary decides whether to cross it. There is no
    partitioning here, so this is the single place that decides what a run
    covers.

    ``today`` defaults to the current UTC date and exists for tests.
    """
    if today is None:
        today = timestamp_utils.get_current_time_utc().date()
    lookback = today - datetime.timedelta(days=_constants.LOOKBACK_DAYS)
    months = {today.replace(day=1), lookback.replace(day=1)}
    return tuple(
        month.strftime(_constants.DATE_FORMAT)
        for month in sorted(months, reverse=True)
    )


def fetch_categories(request: SiteRequest) -> list[dict[str, Any]]:
    """Every category the site's token is entitled to reach.

    Unpaginated: the endpoint returns the whole entitlement list at once.
    """
    site = request.site
    logger = request.logger
    params = {
        _constants.SELLER_ID_PARAM: request.seller_id,
        _constants.SITE_ID_PARAM: site.site_id,
    }
    response = _client.request_with_retries(
        _constants.CATEGORIES_ENDPOINT,
        request.headers,
        params,
        request.budget,
        logger,
    )
    _client.raise_for_status(response, logger)
    body = response.json()
    if not isinstance(body, dict):
        raise RuntimeError(
            f"The Nubimetrics Categories endpoint returned "
            f"{type(body).__name__} for {site.site_id}, not the documented "
            f"object with a 'categories' array."
        )
    # ``.get`` only defaults when the key is absent; an explicit null has to
    # coalesce to an empty list as well.
    categories = _client.first_present(body, _CATEGORIES_KEYS) or []
    if not isinstance(categories, list):
        raise RuntimeError(
            f"The Nubimetrics Categories endpoint returned a non-array "
            f"'categories' value for {site.site_id}."
        )
    logger.info(
        f"Nubimetrics returned {len(categories)} categories for "
        f"{site.site_id} ({site.country})"
    )
    return [item for item in categories if isinstance(item, dict)]


def to_category_records(
    site: _constants.SiteConfig, categories: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """The entitlement list normalized into loadable records."""
    retrieved_at = timestamp_utils.get_current_time_utc().isoformat()
    return [
        {
            _constants.SITE_ID_COLUMN: site.site_id,
            # Stripped, like category_ids: the listings fan-out builds its
            # CategoryId query params from this column, so a padded value
            # would pass the drift check yet key that category's rows
            # differently from every prior month's.
            _constants.CATEGORY_ID_COLUMN: str(
                _client.first_present(category, _CATEGORY_ID_KEYS) or ""
            ).strip(),
            _constants.CATEGORY_NAME_COLUMN: str(
                _client.first_present(category, _CATEGORY_NAME_KEYS) or ""
            ),
            _constants.ORIGINAL_NAME_COLUMN: str(
                _client.first_present(category, _ORIGINAL_NAME_KEYS) or ""
            ),
            _constants.PATH_FROM_ROOT_COLUMN: _client.first_present(
                category, _PATH_FROM_ROOT_KEYS
            ),
            _constants.DATA_COLUMN: category,
            _constants.RETRIEVED_AT_KEY: retrieved_at,
        }
        for category in categories
    ]


def category_ids(categories: list[dict[str, Any]]) -> tuple[str, ...]:
    """The category ids in an entitlement response, blanks and repeats dropped.

    De-duplicated because a repeat would otherwise be fetched twice: double
    the pages and budget for one category, two workers writing rows for the
    same MERGE key with independently restarting ordinals, and the QUALIFY
    tiebreak choosing arbitrarily between them. It would also make the drift
    report contradict itself, since the comparison is by set while the count
    reported is the list length.

    ``dict.fromkeys`` rather than a set: order is preserved, so the fan-out
    and the logs follow the vendor's own ordering.
    """
    return tuple(
        dict.fromkeys(
            str(_client.first_present(category, _CATEGORY_ID_KEYS)).strip()
            for category in categories
            if str(
                _client.first_present(category, _CATEGORY_ID_KEYS) or ""
            ).strip()
        )
    )


def check_category_drift(
    request: SiteRequest, live_ids: tuple[str, ...]
) -> CategoryDrift:
    """Compares the live entitlement list against the purchased one.

    GDPM-10195 asks for the subscribed categories to be validated against a
    live API response, which is what this is.

    Drift is reported, not fatal: the vendor's documentation says entitlements
    change when categories are bought or a category's id changes, so a
    mismatch is news rather than a fault. An empty list does raise, because
    the run would otherwise fetch nothing and report success.
    """
    site = request.site
    if not live_ids:
        raise RuntimeError(
            f"The Nubimetrics Categories endpoint returned no usable "
            f"category ids for {site.site_id} ({site.country}), so there is "
            f"nothing to pull. Check the raw response first: if it does hold "
            f"categories, the key casing differs from the "
            f"{_CATEGORIES_KEYS} / {_CATEGORY_ID_KEYS} this module reads and "
            f"the fix is there, not in the credentials. Otherwise the token "
            f"has lost its entitlements, or the seller id in "
            f"{site.seller_id_env_var} no longer matches the token."
        )

    expected = set(site.expected_category_ids)
    live = set(live_ids)
    drift = CategoryDrift(
        missing=tuple(sorted(expected - live)),
        unexpected=tuple(sorted(live - expected)),
        live_count=len(live_ids),
    )
    logger = request.logger
    if drift.matches:
        logger.info(
            f"{site.site_id} entitlements match config: {drift.summary()}"
        )
    else:
        logger.warning(
            f"{site.site_id} entitlements have drifted from the "
            f"expected_category_ids in _constants.py - {drift.summary()}. "
            f"Pulling whatever the endpoint reports; update the constant if "
            f"the change is intended."
        )
    return drift


def _iter_category_month(
    request: SiteRequest, category_id: str, report_month: str
) -> collections.abc.Iterator[dict[str, Any]]:
    """Yields one category-month's listings, a page at a time.

    A generator rather than a list: accumulating the whole category first
    would defeat the streaming upload above it, since PAGE_SIZE (300) and
    MAX_PAGES_PER_CATEGORY (500) together permit 150,000 listings for a single
    category-month.
    """
    site = request.site
    logger = request.logger
    total = 0
    token: Optional[str] = None
    for page in range(_constants.MAX_PAGES_PER_CATEGORY):
        params = {
            _constants.SELLER_ID_PARAM: request.seller_id,
            _constants.SITE_ID_PARAM: site.site_id,
            _constants.DATE_PARAM: report_month,
            _constants.CATEGORY_ID_PARAM: category_id,
        }
        page_headers = dict(request.headers)
        if token:
            page_headers[_constants.CONTINUATION_TOKEN_HEADER] = token
        response = _client.request_with_retries(
            _constants.SALES_LISTINGS_ENDPOINT,
            page_headers,
            params,
            request.budget,
            logger,
        )
        if response.status_code == _client.NO_DATA_STATUS:
            # A 404 answering a continuation means the token was rejected,
            # not that the month is empty - so it is a truncation, not an end.
            if token:
                raise RuntimeError(
                    f"{site.site_id}/{category_id} {report_month}: the vendor "
                    f"rejected the continuation token at page {page + 1} "
                    f"({_client.NO_DATA_STATUS}), so this category-month is "
                    f"TRUNCATED at {total} listings. Failing rather than "
                    f"loading a partial month; re-materialize, and the open "
                    f"month self-heals on the next daily run."
                )
            # Normal for the open month before its first publish, and
            # indistinguishable from an empty category, so check_month_counts
            # decides whether an empty month is credible.
            logger.info(
                f"{site.site_id}/{category_id} {report_month}: the vendor "
                f"reports no data for this month."
            )
            break
        _client.raise_for_status(response, logger)
        page_result = _client.extract_page(response)
        token = page_result.token
        yield from page_result.records
        total += len(page_result.records)

        if not page_result.records:
            # An empty page ends the category, so a token that never clears
            # cannot spin forever - but if the vendor says more follow, that
            # is a truncation and must be reported, not swallowed.
            if page_result.has_more is True or page_result.token:
                raise RuntimeError(
                    f"{site.site_id}/{category_id} {report_month}: page "
                    f"{page + 1} came back empty while the vendor still "
                    f"reports more pages, so this category-month is "
                    f"TRUNCATED at {total} listings. Failing rather than "
                    f"loading a partial month; a transient vendor fault is "
                    f"the likeliest cause, so re-materialize."
                )
            if page > 0:
                # We only asked for this page because the last one gave us a
                # token, so an empty one is suspect - though a stale final
                # token is the likelier reading, hence a warning.
                logger.warning(
                    f"{site.site_id}/{category_id} {report_month}: page "
                    f"{page + 1} came back empty with no token after a "
                    f"continuation, ending the category at {total} listings. "
                    f"Either the vendor's last token was stale or that page "
                    f"body was unreadable; compare the count against the "
                    f"other markets before trusting it."
                )
            break
        if token:
            continue

        # No token. Whether that is the clean end of the category depends on
        # what the vendor said, which is why extract_page reports the flag
        # rather than folding it into the token.
        if page_result.has_more is True:
            # Unambiguous: the vendor says there are more pages and we could
            # not find the token. The category-month IS truncated.
            raise RuntimeError(
                f"{site.site_id}/{category_id} {report_month}: the vendor "
                f"reports more pages after page {page + 1} but no "
                f"continuation token was found in the body or the headers, so "
                f"this category-month is TRUNCATED at {total} listings. "
                f"Failing rather than loading a partial month. The token's "
                f"location is undocumented; capture this response and extend "
                f"_client.extract_page."
            )
        if (
            page_result.has_more is None
            and len(page_result.records) == _constants.PAGE_SIZE
        ):
            # The vendor said nothing either way. A page filled to exactly the
            # page size is the tell, since the vendor fills a page only when
            # more rows exist - but a category whose count is an exact
            # multiple of the page size would look the same, hence "likely".
            logger.warning(
                f"{site.site_id}/{category_id} {report_month}: page "
                f"{page + 1} returned exactly {_constants.PAGE_SIZE} "
                f"listings, the vendor's page size, with no continuation "
                f"token and no more-pages flag. This category-month is very "
                f"likely TRUNCATED, though an exact multiple of the page size "
                f"would look identical. Capture this response and extend "
                f"_client.extract_page."
            )
        break
    else:
        raise RuntimeError(
            f"Stopped paging {site.site_id}/{category_id} for {report_month} "
            f"at the {_constants.MAX_PAGES_PER_CATEGORY}-page cap with "
            f"{total} listings collected, so this category-month is "
            f"TRUNCATED. Failing rather than loading a partial category: the "
            f"largest measured is 105 pages, so the cap being reached means "
            f"either a token that never cleared or a category that has grown "
            f"far past anything seen - raise MAX_PAGES_PER_CATEGORY only once "
            f"it is the latter."
        )
    logger.info(
        f"{site.site_id}/{category_id} {report_month}: {total} listings over "
        f"{page + 1} page(s)"
    )


class _RecordScope(NamedTuple):
    """The key values every record in one category-month shares.

    Attributes:
        site: Which market the records belong to.
        category_id: The category fetched.
        report_month: The month fetched, normalized to its first day.
        retrieved_at: One timestamp for the whole run, so every record of a
            run carries the same value and the MERGE tiebreak is stable.
    """

    site: _constants.SiteConfig
    category_id: str
    report_month: str
    retrieved_at: str


def _listing_record(
    scope: _RecordScope, listing: dict[str, Any], source_row: int
) -> Optional[dict[str, Any]]:
    """One listing as a loadable record, or None if it has no usable id.

    ``source_row`` counts within the category, not across the whole fetch.
    That is both sufficient and necessary: the MERGE only needs a tiebreak
    within a key, which always shares one category, and a global counter
    could not be deterministic once categories are fetched concurrently.
    """
    listing_id = str(
        _client.first_present(listing, _LISTING_ID_KEYS) or ""
    ).strip()
    if not listing_id:
        return None
    return {
        _constants.SITE_ID_COLUMN: scope.site.site_id,
        _constants.CATEGORY_ID_COLUMN: scope.category_id,
        _constants.REPORT_MONTH_COLUMN: scope.report_month,
        _constants.LISTING_ID_COLUMN: listing_id,
        _constants.DATA_COLUMN: listing,
        _constants.RETRIEVED_AT_KEY: scope.retrieved_at,
        _constants.SOURCE_ROW_KEY: source_row,
    }


class _CategoryTally(NamedTuple):
    """What one category worker produced.

    Attributes:
        report_month: The month fetched, so counts can be judged per month -
            an empty open month is normal, an empty closed one is not.
        category_id: The category fetched.
        kept: Records handed to the queue.
        blank_ids: Listings dropped for having no usable id.
    """

    report_month: str
    category_id: str
    kept: int
    blank_ids: int


class _Abandoned(Exception):
    """Raised inside a worker when the consumer has stopped iterating.

    Not a failure: it is how a worker unwinds once nobody is draining the
    queue, so the pool can shut down instead of blocking forever.
    """


def _drain(record_queue: "queue.Queue[Optional[dict[str, Any]]]") -> None:
    """An emptied queue, so a worker blocked on a full one can see the stop flag.

    ``put`` polls the flag between attempts, but only reaches that poll when it
    is not blocked, so abandoning the stream has to make room.
    """
    while True:
        try:
            record_queue.get_nowait()
        except queue.Empty:
            return


def _submit_all(
    pool: concurrent.futures.ThreadPoolExecutor,
    tasks: collections.abc.Sequence[
        collections.abc.Callable[
            [collections.abc.Callable[[dict[str, Any]], None]], Any
        ]
    ],
    put: collections.abc.Callable[[dict[str, Any]], None],
    stop: threading.Event,
    record_queue: "queue.Queue[Optional[dict[str, Any]]]",
) -> list["concurrent.futures.Future[Any]"]:
    """Every task submitted, or nothing left running if submission fails.

    One at a time rather than a comprehension: a later submit raising leaves the
    earlier futures running, and stopping them needs the partial list. submit
    does raise on a constrained container ("can't start new thread").
    """
    futures: list["concurrent.futures.Future[Any]"] = []
    try:
        for task in tasks:
            futures.append(pool.submit(task, put))
    except BaseException:
        # Started workers see the flag in `put`, but not while blocked on a full
        # queue with no consumer yet - so drain as they unwind.
        stop.set()
        for pending in futures:
            pending.cancel()
        _drain(record_queue)
        pool.shutdown(wait=True)
        raise
    return futures


def _stream_from_pool(
    tasks: collections.abc.Sequence[
        collections.abc.Callable[
            [collections.abc.Callable[[dict[str, Any]], None]], Any
        ]
    ],
    max_workers: int,
    queue_size: int,
) -> collections.abc.Generator[Any, None, None]:
    """Runs ``tasks`` concurrently, yielding what they push, then their results.

    Each task receives a ``put`` callable and pushes records through it. This
    yields every pushed record as it arrives, and finally one list of the
    tasks' return values.

    The queue is bounded, so ``put`` blocks when it is full. That backpressure
    is the point: without it the fastest tasks would race ahead and the queue
    would grow to hold everything, which is what streaming exists to avoid.

    A task that raises has its exception re-raised here, on the consuming side,
    so a failure surfaces as this generator failing rather than as a silently
    short stream.

    If the consumer stops early - an exception downstream, or Dagster
    terminating the step - the workers must not be left blocked in ``put``
    with nobody draining. They poll a stop flag while waiting for queue room
    and unwind through _Abandoned, and the pool is shut down explicitly rather
    than by a ``with`` block, whose exit would wait on those blocked workers.
    Measured before this: the process hung indefinitely and had to be killed.
    """
    record_queue: queue.Queue[Optional[dict[str, Any]]] = queue.Queue(
        maxsize=queue_size
    )
    results: list[Any] = []
    failures: list[BaseException] = []
    stop = threading.Event()

    def put(record: dict[str, Any]) -> None:
        """Hands one record to the consumer, or unwinds if it has gone."""
        while True:
            if stop.is_set():
                raise _Abandoned()
            try:
                # Timed rather than blocking, so the stop flag is seen even
                # when the queue stays full.
                record_queue.put(record, timeout=_QUEUE_POLL_SECONDS)
                return
            except queue.Full:
                continue

    def collect(
        submitted: list["concurrent.futures.Future[Any]"],
    ) -> None:
        """Waits for every task, then closes the queue with a sentinel.

        The sentinel is enqueued in a finally, so however the wait ends the
        consumer is released. Without it a dying collector left the consumer
        blocked on an untimed ``queue.get`` forever - a step that hung silently
        holding its concurrency slot rather than failing.

        Failures are read off each future rather than caught: ``exception``
        hands back whatever a task raised instead of re-raising it, so nothing
        here needs a handler wide enough to catch every error a worker can
        produce, and no error can be lost to a narrower one.
        """
        try:
            for future in concurrent.futures.as_completed(submitted):
                # Cancelled before it ran, so the consumer went away rather
                # than anything failing. Asked for its exception, a cancelled
                # future raises instead of answering, hence the check first.
                if future.cancelled():
                    continue
                error = future.exception()
                if error is None:
                    results.append(future.result())
                    continue
                if isinstance(error, _Abandoned):
                    # Started, then saw the stop flag. Also not a failure.
                    continue
                failures.append(error)
                # The run is doomed: the consumer will re-raise this. Stop the
                # rest now rather than letting queued categories keep issuing
                # and retrying vendor requests for minutes against the shared
                # daily allowance.
                stop.set()
                for pending in submitted:
                    pending.cancel()
                # Best-effort: cancel() only stops what had not started, and a
                # task already inside a request holds the run until it returns,
                # since pool.shutdown waits for it.
                break
        finally:
            record_queue.put(None)

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=max_workers)
    # Submitted here, not inside the collector: a task can put its first record
    # the instant it is submitted, so the collector might not have recorded the
    # futures before the consumer's cleanup tries to cancel them.
    futures = _submit_all(pool, tasks, put, stop, record_queue)
    closer = threading.Thread(target=collect, args=(futures,), daemon=True)
    closer.start()
    try:
        while True:
            record = record_queue.get()
            if record is None:
                break
            yield record
    finally:
        stop.set()
        # Cancel before draining. cancel() succeeds only for tasks that have
        # not started, which is exactly the set worth stopping; the ones already
        # in flight see the stop flag in `put` and unwind through _Abandoned.
        for future in futures:
            future.cancel()
        # Unblocks a worker currently waiting for room; the rest see the flag.
        _drain(record_queue)
        closer.join()
        pool.shutdown(wait=True)

    if failures:
        raise failures[0]
    yield results


def _check_blank_id_rate(
    request: SiteRequest, report_month: str, kept: int, blank_ids: int
) -> None:
    """Raises when too many listings arrived with no usable id.

    A blank id cannot be keyed, so those rows are dropped. Above a small share
    of a market-month the cause is systemic - the payload's id field is not
    named any casing this module reads - and dropping silently would load a
    biased fraction while reporting success. Failing over one bad listing would
    instead block every good row beside it, and every retry would fail
    identically, so the threshold is proportional.
    """
    if not blank_ids:
        return

    site = request.site
    seen = kept + blank_ids
    # A rate needs a sample: one blank of three is 33% but says nothing, so
    # below one page only an entirely blank result counts as systemic.
    rate_is_judgeable = seen >= _constants.PAGE_SIZE
    if seen == blank_ids or (
        rate_is_judgeable
        and blank_ids / seen > _constants.MAX_BLANK_LISTING_ID_RATE
    ):
        raise RuntimeError(
            f"{blank_ids} of {seen} Nubimetrics listings for {site.site_id} "
            f"{report_month} carry no usable id under any of "
            f"{_LISTING_ID_KEYS}, above the "
            f"{_constants.MAX_BLANK_LISTING_ID_RATE:.0%} a sloppy feed would "
            f"explain. The id is part of the MERGE key, so these rows cannot "
            f"be loaded. Inspect a raw payload: if the field is named "
            f"differently, add the casing to _LISTING_ID_KEYS in _api.py."
        )
    request.logger.warning(
        f"Dropped {blank_ids} of {seen} {site.site_id} listings for "
        f"{report_month} for having no usable id. Below the "
        f"{_constants.MAX_BLANK_LISTING_ID_RATE:.0%} threshold, so the "
        f"month still loaded. The dropped rows are NOT recoverable from the "
        f"staged file - they are filtered before it is written - so raise the "
        f"casing with the vendor if the count grows."
    )


class MonthTally(NamedTuple):
    """How many records one month produced.

    Attributes:
        report_month: The month, normalized to its first day.
        kept: Records yielded for it.
        blank_ids: Listings dropped for having no usable id.
    """

    report_month: str
    kept: int
    blank_ids: int


def _tally_months(
    request: SiteRequest,
    report_months: tuple[str, ...],
    category_tallies: list[_CategoryTally],
    category_count: int,
) -> list[MonthTally]:
    """One total per month, each checked for blank ids as it is computed.

    Grouped per month rather than reported in one figure because the two
    months a run covers are not equivalent: an empty open month is normal in
    its first days, an empty closed one is a fault.
    """
    by_month = {month: [0, 0] for month in report_months}
    for tally in category_tallies:
        by_month[tally.report_month][0] += tally.kept
        by_month[tally.report_month][1] += tally.blank_ids

    months = []
    for report_month, (kept, blank_ids) in by_month.items():
        _check_blank_id_rate(request, report_month, kept, blank_ids)
        request.logger.info(
            f"{request.site.site_id} {report_month}: {kept} listing records "
            f"over {category_count} categories"
        )
        months.append(MonthTally(report_month, kept, blank_ids))
    return months


def iter_sales_listings(
    request: SiteRequest,
    live_category_ids: tuple[str, ...],
    report_months: tuple[str, ...],
    tallies_out: Optional[list[MonthTally]] = None,
) -> collections.abc.Iterator[dict[str, Any]]:
    """Yields loadable records for every category across the given months.

    One task per (month, category), run by a pool of
    MAX_CONCURRENT_CATEGORIES workers: they are independent requests and
    measurement put 96% of a run's time in vendor latency. Pages within a
    category stay sequential, because page N+1 needs the continuation token
    that arrives with page N.

    Streamed through a bounded queue, so memory stays flat however many
    listings the months hold. Record order across tasks is therefore not
    deterministic, which does not matter: the MERGE tiebreak is per
    (month, category), and one worker fetches each of those sequentially.

    Every record carries its own ``report_month``, so a single file can hold
    several months and the MERGE still replaces each month's rows separately.

    ``tallies_out``, if given, receives one MonthTally per month once the
    stream is exhausted. Counts have to be judged per month by the caller: an
    empty open month is normal early on, an empty closed one is not.
    """
    retrieved_at = timestamp_utils.get_current_time_utc().isoformat()

    def make_task(
        report_month: str, category_id: str
    ) -> collections.abc.Callable[
        [collections.abc.Callable[[dict[str, Any]], None]], _CategoryTally
    ]:
        """Builds the closure that fetches one category for one month."""
        scope = _RecordScope(
            request.site, category_id, report_month, retrieved_at
        )

        def task(
            put: collections.abc.Callable[[dict[str, Any]], None],
        ) -> _CategoryTally:
            kept = 0
            blank = 0
            listings = _iter_category_month(request, category_id, report_month)
            for source_row, listing in enumerate(listings):
                record = _listing_record(scope, listing, source_row)
                if record is None:
                    blank += 1
                    request.logger.warning(
                        f"Dropping a {request.site.site_id} listing in "
                        f"{category_id} for {report_month} with no usable id "
                        f"under any of {_LISTING_ID_KEYS}; it could not be "
                        f"keyed."
                    )
                    continue
                put(record)
                kept += 1
            return _CategoryTally(report_month, category_id, kept, blank)

        return task

    tasks = [
        make_task(report_month, category_id)
        for report_month in report_months
        for category_id in live_category_ids
    ]
    workers = min(_constants.MAX_CONCURRENT_CATEGORIES, max(1, len(tasks)))
    category_tallies: list[_CategoryTally] = []
    for item in _stream_from_pool(
        tasks,
        max_workers=workers,
        queue_size=_constants.RECORD_QUEUE_SIZE,
    ):
        if isinstance(item, list):
            category_tallies = item
        else:
            yield item

    months = _tally_months(
        request, report_months, category_tallies, len(live_category_ids)
    )
    if tallies_out is not None:
        tallies_out.extend(months)

    request.logger.info(
        f"{request.site.site_id}: {sum(month.kept for month in months)} "
        f"listing records over {len(live_category_ids)} categories and "
        f"{len(report_months)} month(s), using {request.budget.calls_made} "
        f"API calls across {workers} concurrent workers"
    )
