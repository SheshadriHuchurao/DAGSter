"""Thread-safe request rate limiting for TikTok Shop API calls."""

from __future__ import annotations

import random
import threading
import time
from typing import Optional

from .. import constants


class RateLimiter:
    """Simple rate limiter that enforces spacing between API requests.

    Thread-safe: multiple worker threads sharing the limiter each claim
    the next allowed timestamp atomically and then sleep outside the
    lock so claims do not serialize on one another.

    A separate ``_backoff_until`` cursor tracks an explicit cooldown
    floor advanced only by ``apply_backoff()``. ``wait()`` re-checks
    this cursor after sleeping so a worker that reserved a slot before
    a peer received a 429 is forced to wait out the cooldown rather
    than firing during the enforced backoff window.
    """

    def __init__(self, base_delay: float) -> None:
        """Initialize the limiter with the minimum delay between requests."""

        self._base_delay = base_delay
        self._next_request_ts = 0.0
        self._backoff_until = 0.0
        self._lock = threading.Lock()

    def wait(self) -> None:
        """Sleep until the next request is allowed.

        Loops so that a backoff applied by another worker after this
        worker reserved its slot is honored: the slot is yielded and a
        new one is claimed inside the cooldown window.
        """

        while True:
            with self._lock:
                now = time.monotonic()
                slot = max(self._next_request_ts, self._backoff_until, now)
                self._next_request_ts = slot + self._base_delay
            delay = slot - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            with self._lock:
                # If a concurrent ``apply_backoff()`` advanced the
                # cooldown floor past our slot while we were sleeping,
                # claim a fresh slot inside the new window.
                if self._backoff_until <= slot:
                    return
            continue

    def apply_backoff(self, wait_seconds: float) -> None:
        """A cooldown holding every request until ``wait_seconds`` from now.

        The deadline is absolute, so overlapping calls are idempotent:
        three workers reacting to one throttling burst converge on a
        single cooldown instead of chaining three of them.
        """

        with self._lock:
            wait_seconds = max(wait_seconds, self._base_delay)
            new_floor = time.monotonic() + wait_seconds
            self._backoff_until = max(self._backoff_until, new_floor)
            self._next_request_ts = max(
                self._next_request_ts, self._backoff_until
            )


def throttled_wait_seconds(
    retry_after: Optional[float], attempt: int, cap: float
) -> float:
    """Seconds to wait before retrying a throttled request.

    Follows TikTok's guidance: honour ``Retry-After`` when the response
    carries one (``retry_after`` is ``None`` exactly when it did not), and
    otherwise double per attempt up to ``cap``. A server-supplied wait is
    never shortened -- jitter goes on top. Only the share named by
    :data:`~sharkninja.tiktok_shop.constants.RATE_LIMIT_JITTER_FRACTION` is
    randomised, keeping a floor under the wait.
    """

    jitter = constants.RATE_LIMIT_JITTER_FRACTION
    # A non-positive value is treated as absent rather than obeyed.
    # ``_parse_retry_after`` floors at zero, so a header carrying an
    # already-past HTTP-date arrives here as 0.0 -- honouring that literally
    # would return a zero wait and spend the whole retry budget without ever
    # pausing, which is the opposite of what a 429 asked for.
    if retry_after is not None and retry_after > 0:
        return retry_after + random.uniform(0.0, retry_after * jitter)
    exponential = min(cap, float(2**attempt))
    fixed = exponential * (1.0 - jitter)
    return fixed + random.uniform(0.0, exponential - fixed)


# Two limiters, because only the per-item detail endpoints
# (``/analytics/<v>/shop_{videos,skus}/{id}/performance``) return 429 /
# 36009002 under load. Everything else -- paginated lists and funnels, orders,
# products, returns -- never has, so pacing it at the detail rate only spent
# time in ``time.sleep``.
#
# The split needs no request routing: ``utils._signed_get`` is called only by
# the detail fetcher and ``utils._fetch_page`` only by the paginated walks.
DETAIL_RATE_LIMITER = RateLimiter(
    base_delay=constants.DETAIL_REQUEST_DELAY_SECONDS
)
BULK_RATE_LIMITER = RateLimiter(
    base_delay=constants.BULK_REQUEST_DELAY_SECONDS
)
