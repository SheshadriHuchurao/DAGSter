"""Shared helpers for TikTok per-item performance detail API calls."""

from __future__ import annotations

import concurrent.futures
import dataclasses
import datetime
import time
from typing import Callable, Iterable, NamedTuple, Optional

import requests

import dagster

from .. import constants as tiktok_constants
from . import _rate_limit, utils
from .utils import _RATE_LIMITER, _signed_get

_SKIPPABLE_CODES = frozenset(
    {
        28001007,  # item not found
        28001022,  # invalid start/end time (date outside API range)
    }
)

DateRange = tuple[datetime.date, datetime.date]


class DetailResults(NamedTuple):
    """The outcome of fetching detail for a list of items.

    ``skipped`` and ``failed`` are kept apart because they mean opposite
    things. A skip is expected: the item is newer than the requested window
    or no longer exists, and no run would ever have retrieved it. A failure
    is an item that should have returned data and did not, which is what
    makes a rebuilt table untrustworthy.
    """

    records: list[dict]
    skipped: list[str]
    failed: list[str]


@dataclasses.dataclass(frozen=True)
class DetailFetcher:
    """Parameterized helper for fetching per-item performance detail."""

    path_template: str
    id_field: str
    label: str
    # Number of concurrent worker threads used by ``fetch_for_range``.
    # Defaults to 1 (sequential) so callers opt in to concurrency. Each
    # worker shares ``_RATE_LIMITER``, the detail-endpoint limiter, so total
    # request throughput against the throttled endpoint is still bounded.
    max_workers: int = dataclasses.field(default=1)

    def fetch_detail(
        self,
        auth: utils.ApiCredentials,
        item_id: str,
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> dict:
        """Fetch performance detail for a single item over a date range."""

        path = self.path_template.format(item_id=item_id)
        uri = f"https://open-api.tiktokglobalshop.com{path}"

        response = _signed_get(
            auth,
            uri,
            path,
            {
                "shop_cipher": auth.shop_cipher,
                "start_date_ge": start_date.isoformat(),
                "end_date_lt": end_date.isoformat(),
                "granularity": "1D",
                "currency": "USD",
            },
        )
        if response.status_code != 200:
            raise utils.error_from_response(
                response,
                f"{self.label} detail API Error: "
                f"{response.status_code} | {response.text}",
            )
        payload = response.json()
        code = payload.get("code")
        if code not in (None, 0):
            raise utils.error_from_response(
                response,
                f"{self.label} detail API Error: " f"{code} | {payload}",
            )
        return payload

    def fetch_with_retry(
        self,
        context: dagster.AssetExecutionContext,
        auth: utils.ApiCredentials,
        item_id: str,
        date_range: DateRange,
    ) -> Optional[dict]:
        """Fetch detail for a single item with retry."""

        start_date, end_date = date_range
        attempt = 0
        seen_throttling = False
        while True:
            try:
                data = self.fetch_detail(auth, item_id, start_date, end_date)
                detail = data.get("data", {})
                detail[self.id_field] = item_id
                return detail
            except utils.TikTokAPIError as exc:
                if exc.code in _SKIPPABLE_CODES:
                    context.log.warning(
                        "%s %s skipped (code %s), skipping",
                        self.label,
                        item_id,
                        exc.code,
                    )
                    return None
                throttled = utils.is_rate_limited(exc)
                seen_throttling = seen_throttling or throttled
                # A throttling burst reaches one item as interleaved 429s
                # and 5xx, so the wider budget sticks once TikTok has
                # throttled it; scoring those 5xx against the narrow
                # per-item budget fails the asset mid-burst.
                budget = (
                    tiktok_constants.API_ERROR_MAX_RETRIES
                    if seen_throttling
                    else tiktok_constants.DETAIL_ITEM_MAX_RETRIES
                )
                if not exc.retryable:
                    raise
                if attempt >= budget:
                    if seen_throttling:
                        _mark_throttled_burst(exc)
                    raise
                wait = _rate_limit.throttled_wait_seconds(
                    exc.wait_seconds,
                    attempt + 1,
                    tiktok_constants.RATE_LIMIT_BACKOFF_CAP_SECONDS,
                )
                context.log.warning(
                    "%s %s detail request failed "
                    "(status=%s, code=%s). "
                    "Retry %s/%s in %s seconds.",
                    self.label,
                    item_id,
                    exc.status_code,
                    exc.code,
                    attempt + 1,
                    budget,
                    wait,
                )
                # Apply the limiter backoff only when TikTok explicitly
                # signals rate limiting. For per-item flakes (5xx, 504)
                # we sleep this worker only -- penalizing the global
                # limiter would serialize every other worker behind one
                # bad item.
                if throttled:
                    _RATE_LIMITER.apply_backoff(wait)
                time.sleep(wait)
                attempt += 1
            except (
                requests.exceptions.ReadTimeout,
                requests.exceptions.ConnectionError,
                requests.exceptions.ChunkedEncodingError,
            ) as exc:
                if attempt >= tiktok_constants.DETAIL_ITEM_MAX_RETRIES:
                    raise
                wait = 2 ** (attempt + 1)
                context.log.warning(
                    "%s %s detail request transport error (%s). "
                    "Retry %s/%s in %s seconds.",
                    self.label,
                    item_id,
                    type(exc).__name__,
                    attempt + 1,
                    tiktok_constants.DETAIL_ITEM_MAX_RETRIES,
                    wait,
                )
                time.sleep(wait)
                attempt += 1

    def fetch_for_range(
        self,
        context: dagster.AssetExecutionContext,
        auth: utils.ApiCredentials,
        item_ids: list[str],
        date_range: DateRange,
    ) -> DetailResults:
        """Fetch detail for each item across the full date range.

        An item whose retries are exhausted by a per-item upstream timeout
        (HTTP 504, code ``36009007``) or by throttling (HTTP 429, code
        ``36009002``) is logged, added to ``failed`` and left behind rather
        than aborting the materialization -- see
        :func:`_is_recoverable_item_failure`. Every other error, service-wide
        5xx outages included, is re-raised so the asset fails fast instead of
        publishing a partial result.

        The run also stops early once too many items have failed; see
        :meth:`_is_degraded`.

        When ``self.max_workers > 1`` items are fetched concurrently in a
        thread pool. Result order matches ``item_ids`` regardless of
        completion order so downstream consumers see deterministic output.
        """

        if self.max_workers <= 1 or len(item_ids) <= 1:
            return self._fetch_for_range_sequential(
                context, auth, item_ids, date_range
            )
        return self._fetch_for_range_concurrent(
            context, auth, item_ids, date_range
        )

    def _fetch_for_range_sequential(
        self,
        context: dagster.AssetExecutionContext,
        auth: utils.ApiCredentials,
        item_ids: list[str],
        date_range: DateRange,
    ) -> DetailResults:
        """Sequential implementation kept for the single-worker path."""

        records: list[dict] = []
        skipped: list[str] = []
        failed: list[str] = []
        throttled_streak = 0
        for item_id in item_ids:
            try:
                detail = self.fetch_with_retry(
                    context, auth, item_id, date_range
                )
            except utils.TikTokAPIError as exc:
                if not _is_recoverable_item_failure(exc):
                    raise
                context.log.warning(
                    "%s %s detail giving up after retries "
                    "(status=%s, code=%s). Skipping item.",
                    self.label,
                    item_id,
                    exc.status_code,
                    exc.code,
                )
                failed.append(item_id)
                # The burst marker counts too: bursts that each end on a 5xx
                # would otherwise reset the streak and never trip the guard.
                throttled = utils.is_rate_limited(exc) or getattr(
                    exc, _THROTTLED_BURST, False
                )
                throttled_streak = throttled_streak + 1 if throttled else 0
                if self._is_degraded(
                    context,
                    _Progress(
                        fetched=len(records),
                        failed=len(failed),
                        requested=len(item_ids),
                        throttled_streak=throttled_streak,
                    ),
                ):
                    break
                continue
            # A skip is an answered request too -- the endpoint replied that
            # the item is outside the window or gone -- so it ends a streak.
            throttled_streak = 0
            if detail is not None:
                records.append(detail)
            else:
                skipped.append(item_id)
        return DetailResults(records, skipped, failed)

    def _fetch_for_range_concurrent(
        self,
        context: dagster.AssetExecutionContext,
        auth: utils.ApiCredentials,
        item_ids: list[str],
        date_range: DateRange,
    ) -> DetailResults:
        """Thread-pool implementation that preserves input order."""

        slots: list[Optional[dict]] = [None] * len(item_ids)
        skipped: list[str] = []
        failed: list[str] = []
        consumed: set[concurrent.futures.Future] = set()
        throttled_streak = 0

        def _consume(future: concurrent.futures.Future, index: int) -> None:
            nonlocal throttled_streak
            item_id = item_ids[index]
            consumed.add(future)
            try:
                detail = future.result()
            except utils.TikTokAPIError as exc:
                if not _is_recoverable_item_failure(exc):
                    raise
                context.log.warning(
                    "%s %s detail giving up after retries "
                    "(status=%s, code=%s). Skipping item.",
                    self.label,
                    item_id,
                    exc.status_code,
                    exc.code,
                )
                failed.append(item_id)
                # The burst marker counts too: bursts that each end on a 5xx
                # would otherwise reset the streak and never trip the guard.
                throttled = utils.is_rate_limited(exc) or getattr(
                    exc, _THROTTLED_BURST, False
                )
                throttled_streak = throttled_streak + 1 if throttled else 0
                if self._is_degraded(
                    context,
                    _Progress(
                        fetched=sum(1 for slot in slots if slot is not None),
                        failed=len(failed),
                        requested=len(item_ids),
                        throttled_streak=throttled_streak,
                    ),
                ):
                    raise _StopFetching() from exc
                return
            throttled_streak = 0
            if detail is not None:
                slots[index] = detail
            else:
                skipped.append(item_id)

        # Submitted in windows rather than all at once: the whole batch up
        # front would hold a Future and two container entries per item for the
        # life of the run, and buys no throughput because the pool runs
        # ``max_workers`` at a time behind one shared rate limiter.
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=self.max_workers
        ) as executor:
            for start in range(
                0, len(item_ids), tiktok_constants.DETAIL_SUBMISSION_WINDOW
            ):
                consumed.clear()
                futures = {
                    executor.submit(
                        self.fetch_with_retry,
                        context,
                        auth,
                        item_ids[index],
                        date_range,
                    ): index
                    for index in range(
                        start,
                        min(
                            start + tiktok_constants.DETAIL_SUBMISSION_WINDOW,
                            len(item_ids),
                        ),
                    )
                }
                try:
                    for future in concurrent.futures.as_completed(futures):
                        _consume(future, futures[future])
                except _StopFetching:
                    # Stopping ends the whole walk, not just this window: the
                    # quota the next window would spend is what ran out.
                    _drain_started(futures, consumed, _consume)
                    break
                except BaseException:
                    # Fail fast: cancel any not-yet-started futures so we do
                    # not wait for thousands of pending items after a fatal
                    # error.
                    _cancel_all(futures)
                    raise
        return DetailResults(
            [slot for slot in slots if slot is not None], skipped, failed
        )

    def _is_degraded(
        self,
        context: dagster.AssetExecutionContext,
        progress: _Progress,
    ) -> bool:
        """Whether to stop fetching and keep what this run already has.

        Two signals, because neither covers the other: a share of the batch
        failing means a degraded API, while back-to-back throttling means the
        shared quota is gone, which the share cannot catch on a large batch.
        Stopping is not a failure -- the load merges, so what was fetched is
        kept and what was not is stale again next run.
        """

        budget = _failure_budget(progress.requested)
        streak = tiktok_constants.DETAIL_MAX_CONSECUTIVE_THROTTLES
        if progress.failed <= budget and progress.throttled_streak < streak:
            return False
        context.log.warning(
            "%s detail stopping early: %s of %s items failed, %s throttled "
            "back to back, past the %s failures or %s consecutive throttles "
            "this run tolerates. Keeping the %s fetched so far; the rest stay "
            "outstanding for the next run.",
            self.label,
            progress.failed,
            progress.requested,
            progress.throttled_streak,
            budget,
            streak,
            progress.fetched,
        )
        return True


class _StopFetching(Exception):
    """Signals the worker pool to stop; never leaves this module."""


class _Progress(NamedTuple):
    """What a detail run has actually achieved when it decides to stop.

    ``throttled_streak`` is the run of *throttled* failures ending at this
    item, in completion order; per-item timeouts are excluded deliberately (see
    :data:`~sharkninja.tiktok_shop.constants.DETAIL_MAX_CONSECUTIVE_THROTTLES`).
    No lock guards it: workers only run the request, and every result is
    consumed on the main thread, including in the drain after a stop.
    """

    fetched: int
    failed: int
    requested: int
    throttled_streak: int


def _cancel_all(futures: Iterable[concurrent.futures.Future]) -> None:
    """Cancel every future that has not started yet."""

    for future in futures:
        future.cancel()


def _drain_started(
    futures: dict[concurrent.futures.Future, int],
    consumed: set[concurrent.futures.Future],
    consume: Callable[[concurrent.futures.Future, int], None],
) -> None:
    """Read the futures already running after a stop, and cancel the rest.

    The executor waits for the started ones on the way out whether or not we
    look, so discarding them would throw away records already paid for and
    swallow any fatal error raised inside one.
    """

    _cancel_all(futures)
    for future in futures:
        if future in consumed or future.cancelled():
            continue
        try:
            consume(future, futures[future])
        except _StopFetching:
            continue


def _failure_budget(requested: int) -> int:
    """How many items may fail before the API is treated as degraded.

    Floored, because ten percent of a small batch rounds to zero and would
    stop a run on its first failure.
    """

    return max(
        tiktok_constants.DETAIL_MIN_FAILURE_BUDGET,
        int(requested * tiktok_constants.DETAIL_MAX_MISSING_RATIO),
    )


_TIMEOUT_TIKTOK_CODES = frozenset({36009007})

# Set on the exception a retry loop finally gives up with, when throttling was
# seen on the way. Not a field on ``TikTokAPIError``, which is raised all over
# the module for reasons unrelated to a detail run.
_THROTTLED_BURST = "_tiktok_detail_throttled_burst"


def _mark_throttled_burst(exc: utils.TikTokAPIError) -> None:
    """Records that throttling was seen while retrying this item.

    ``fetch_with_retry`` raises whichever failure happened last, and a
    throttling burst reaches one item as interleaved 429s and 5xx, so the last
    one is often a 5xx even though the quota caused it. Unmarked, that item
    would read as a hard failure and take the asset down mid-burst. Only an
    exhausted retry budget is marked, so a never-retryable error -- a rejected
    credential -- still fails the run.
    """

    setattr(exc, _THROTTLED_BURST, True)


def verify_detail_completeness(
    context: dagster.AssetExecutionContext,
    label: str,
    requested: list[str],
    outcome: DetailResults,
) -> None:
    """Records how complete a detail run was, failing only on no progress.

    The load merges on the item id, so an unfetched item keeps its row and is
    collected next run; failing a partial run would discard good work and
    leave the table older than if it had finished. The one shape still refused
    is a run that requested items and retrieved none, which means the API or
    the credentials are broken rather than busy.
    """

    if not requested:
        return

    if outcome.skipped:
        context.log.info(
            "%s detail skipped %s of %s items as outside the window or "
            "no longer present.",
            label,
            len(outcome.skipped),
            len(requested),
        )

    if not outcome.records:
        raise utils.TikTokAPIError(
            f"{label} detail returned no records for any of "
            f"{len(requested)} items, so this run made no progress at all: "
            f"{len(outcome.skipped)} were skipped as outside the window or "
            f"no longer present, {len(outcome.failed)} failed after retries. "
            "Skips point at the items that were selected; failures point at "
            "the API or the credentials."
        )

    if outcome.failed:
        # ``failed`` covers only the items attempted; an early stop leaves the
        # rest untouched, so report the wider outstanding count.
        outstanding = (
            len(requested) - len(outcome.records) - len(outcome.skipped)
        )
        context.log.warning(
            "%s detail kept %s of %s items; %s stay outstanding for the next "
            "run -- %s failed after retries, %s were never attempted because "
            "the run stopped early.",
            label,
            len(outcome.records),
            len(requested),
            outstanding,
            len(outcome.failed),
            outstanding - len(outcome.failed),
        )


def _is_recoverable_item_failure(exc: utils.TikTokAPIError) -> bool:
    """Whether one item may drop out without discarding the whole run.

    Per-item timeouts (HTTP 504, code ``36009007``) and exhausted throttling
    (HTTP 429, code ``36009002``) both qualify, as does an item whose retry
    budget ran out during a throttling burst even though its final response was
    a 5xx -- see :func:`_mark_throttled_burst`.

    Dropping out is only safe because the detail load *merges* on the item id:
    an unrefetched item keeps its existing row, so a throttled run costs
    freshness rather than data. A run that retrieves nothing at all is still
    refused by :func:`verify_detail_completeness`.
    """

    return (
        exc.status_code == 504
        or exc.code in _TIMEOUT_TIKTOK_CODES
        or utils.is_rate_limited(exc)
        or getattr(exc, _THROTTLED_BURST, False)
    )
