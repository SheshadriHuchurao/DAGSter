"""Low-level HTTP client for the Nubimetrics API.

Throttling, retries, budget accounting and pagination. Knows nothing about
categories or listings, so the domain calls in _api.py stay readable.

Two things make this client unlike the other API modules here. The vendor
sends no rate-limit headers at all, so the quota has to be tracked on this
side rather than read off a response. And a 403 is not retryable: the vendor
uses it both for the IP allowlist and for the daily cap, and neither clears
by trying again in a moment.
"""

import collections.abc
import logging
import threading
import time
from typing import Any, NamedTuple, Optional

import requests

from . import _constants

# 429 and 5xx are worth another attempt. 403 is deliberately absent: see
# NubimetricsForbiddenError.
RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})

# The vendor answers a month it holds no data for with 404 and the body
# {"Code":404,"Message":"Not found data: Month: {0}"} - their own unformatted
# placeholder. Observed live 2026-09-01: September 404s on every category while
# August returns 200 with data for the same one.
#
# So this is an answer, not an error: the current month holds nothing until the
# vendor first publishes into it. Treated as an empty result by the paging
# loop, and excluded from the error-response tally - see record_attempt, where
# it matters more than cosmetically.
NO_DATA_STATUS: int = 404

# Transport failures, which arrive as exceptions rather than status codes and
# so would otherwise bypass the retry loop entirely. Observed live: with five
# markets fanning out concurrently the vendor read-timed out on three of them
# mid-run and the steps died, despite the condition being transient and the
# same run having succeeded minutes earlier.
#
# Timeout covers read and connect; ConnectionError covers dropped sockets and
# SSL handshake failures, both seen in that run. Deliberately not the whole of
# RequestException: InvalidURL or TooManyRedirects would fail identically on
# every attempt, so retrying them only wastes the error budget.
# Transport faults worth another attempt. All four mean the request never
# produced a usable response, and the endpoint is a GET, so retrying is safe.
#
# ChunkedEncodingError and ContentDecodingError are listed EXPLICITLY because
# neither is a ConnectionError subclass - both descend straight from
# RequestException - so the first two entries do not cover them. Observed live
# 2026-09-01: a ChunkedEncodingError wrapping BrokenPipeError(32) killed the
# whole MLA market mid-body-read, because the connection dropped after the
# headers had arrived. Losing a market to a dropped socket is exactly what the
# retry loop exists to prevent.
RETRYABLE_EXCEPTIONS: tuple[type[BaseException], ...] = (
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ContentDecodingError,
)

# The continuation token's location is not documented. The vendor's own notes
# say to page on ``hasMoreResults``, but the sample response in the PDF is a
# bare JSON array with no envelope, which means the token would have to arrive
# as a response header. Both are checked, under the casings a .NET service is
# likely to emit.
# Observed live on 2026-08-31: the vendor sends `results`, `hasMoreResults` and
# `continuationToken`, all in the BODY, camelCase, with no header carrying the
# token. The extra spellings are kept as cheap insurance against the vendor
# changing - they cost one dict lookup each - not because the shape is unknown.
_CONTINUATION_TOKEN_KEYS: tuple[str, ...] = (
    "continuationToken",
    "ContinuationToken",
    "continuation_token",
)
_HAS_MORE_KEYS: tuple[str, ...] = (
    "hasMoreResults",
    "HasMoreResults",
    "has_more_results",
)
# requests' header mapping is case-insensitive, so one spelling of each is
# enough here.
_CONTINUATION_TOKEN_HEADERS: tuple[str, ...] = (
    "ContinuationToken",
    "x-continuation-token",
)
_HAS_MORE_HEADERS: tuple[str, ...] = ("hasMoreResults", "x-has-more-results")
# Checked in order; the first key present wins. PascalCase included for the
# same reason as the token keys above: a .NET serializer behind APIM emits it.
# This list matters most of the five - a missed records key yields no rows
# rather than a null column, and an empty market-month is only a warning on
# the open month, which is the month the daily schedule always targets. A
# camelCase-only list would therefore report success for up to a month.
RECORD_LIST_KEYS: tuple[str, ...] = (
    "listings",
    "Listings",
    "items",
    "Items",
    "results",
    "Results",
    "data",
    "Data",
    "records",
    "Records",
)

# Stands in for a status code when the request never produced one. It is
# EXCLUDED from the error tally by record_attempt: a connection that died before
# the vendor answered is our problem or the network's, not a 4xx/5xx they served,
# and counting it would spend an error budget whose breach they penalise. It
# still counts as a call, because the request was made.
_TRANSPORT_FAILURE_STATUS = 599


class Throttle:
    """The shared clock that spaces request STARTS across worker threads.

    An object rather than a module-level float so the state is mutated through
    an attribute instead of rebound with ``global``, which the repository's
    pylint policy disallows. It also gives the tests a real seam: they drive
    ``claim_slot`` and ``reset`` rather than reaching for a private module
    variable.
    """

    def __init__(self) -> None:
        """A throttle with no slots yet claimed."""
        self._next_allowed_start = 0.0
        self._lock = threading.Lock()

    def claim_slot(self) -> None:
        """The caller's start slot, waited for if it has not arrived.

        The lock covers only the arithmetic, never the sleep. Holding it across
        the sleep serialised the workers - measured concurrency high-water of 1
        with eight configured - because each waited for the previous one's
        interval to elapse before it could even claim a slot.
        """
        with self._lock:
            now = time.monotonic()
            slot = max(now, self._next_allowed_start)
            self._next_allowed_start = (
                slot + _constants.MIN_REQUEST_INTERVAL_SECONDS
            )
        wait = slot - now
        if wait > 0:
            time.sleep(wait)

    def reset(self) -> None:
        """A cleared clock, so the next caller starts at once."""
        with self._lock:
            self._next_allowed_start = 0.0


# Shared by every request in the process: categories are fetched concurrently.
throttle = Throttle()


class Page(NamedTuple):
    """One page of a paginated response.

    ``has_more`` is deliberately three-valued. ``None`` means the vendor said
    nothing either way, which is different from ``False``: the caller can warn
    about a suspected missed token in the unknown case without crying wolf on
    every category whose listing count happens to be a multiple of the page
    size.

    Attributes:
        records: The page's records.
        token: The continuation token, if one was found.
        has_more: The vendor's own more-pages flag, or None if absent.
    """

    records: list[dict[str, Any]]
    token: Optional[str]
    has_more: Optional[bool]


# The vendor answers an out-of-range month with 500 and this sentence, measured
# 2026-09-01: "The period requested is not included in this API service. You can
# only request a current month or the previous month." Matched on a distinctive
# fragment rather than the whole string, so trailing wording changes do not break
# the check.
#
# It matters because 500 is in RETRYABLE_STATUS_CODES, and this particular 500 is
# permanent: retrying spends five calls per month and, worse, five entries against
# the 5% error budget. Probing three out-of-range months drove the measured error
# rate to 90% and tripped BudgetExceededError.
_OUT_OF_RANGE_MARKER = "not included in this api service"


class NubimetricsStatusError(RuntimeError):
    """A 4xx or 5xx response, with the credential-bearing URL removed."""


class NubimetricsRequestError(RuntimeError):
    """A request that could not be sent, with the credential-bearing URL removed."""


class NubimetricsProtocolError(RuntimeError):
    """A 200 response whose body is not a shape the pagination can read."""


class NubimetricsMonthUnavailableError(RuntimeError):
    """A month outside the two the vendor serves was requested."""


class NubimetricsForbiddenError(RuntimeError):
    """A 403 from the vendor, which has two quite different causes.

    The vendor documents 403 as either "authenticated but not permitted" or
    the daily cap being exceeded. Retrying helps with neither, and every
    wasted attempt spends the 5% error budget, so this is raised at once.
    """


class BudgetExceededError(RuntimeError):
    """The run would spend more calls, or error more often, than allowed."""


class RunBudget:
    """Call and error accounting for one region's run.

    The vendor publishes no quota headers, so a run cannot discover its
    remaining allowance by asking. This counts locally instead, which is
    enough because the cap it protects is a per-run share of the daily limit.
    """

    def __init__(
        self,
        max_calls: int,
        max_error_rate: float = _constants.MAX_ERROR_RATE,
    ) -> None:
        self.max_calls = max_calls
        self._max_error_rate = max_error_rate
        # A rate needs a sample, and the floor is NOT scaled to the budget on
        # purpose: a budget smaller than the floor never judges the rate at
        # all. That is the intended behaviour for the single-call categories
        # budget, where one failure would read as 100% and a rate means
        # nothing. The listings budget is far above the floor, so the guard
        # applies there, which is where the volume is.
        self._min_calls_before_error_rate_check = (
            _constants.MIN_CALLS_BEFORE_ERROR_RATE_CHECK
        )
        self.calls_made = 0
        self.requests_made = 0
        self.error_responses = 0
        # Shared across the category workers, so every mutation is guarded.
        # reserve() in particular must be atomic: two workers reading the same
        # count would each believe they had the last call.
        self._lock = threading.Lock()

    @property
    def remaining(self) -> int:
        """Calls still allowed in this run."""
        return max(0, self.max_calls - self.calls_made)

    @property
    def error_rate(self) -> float:
        """Share of attempts so far that came back 4xx or 5xx.

        Attempt-based, matching how the vendor counts requests against its 5%
        error allowance.
        """
        if self.calls_made == 0:
            return 0.0
        return self.error_responses / self.calls_made

    def reserve(self) -> None:
        """One claimed call, or a raise if the run has spent its share.

        Atomic: several category workers claim from one budget concurrently.
        """
        with self._lock:
            if self.calls_made < self.max_calls:
                self.calls_made += 1
                return
        raise BudgetExceededError(
            f"This run has made {self.calls_made} Nubimetrics API calls, "
            f"its whole allowance of {self.max_calls}. Stopping before a "
            f"partial load rather than risking the "
            f"{_constants.MAX_DAILY_API_CALLS}/day account limit, which "
            f"all five markets share. If categories now hold more "
            f"listings than this allows, raise "
            f"the relevant MAX_CALLS_PER_*_RUN in the module's _constants.py."
        )

    def record_attempt(self, status_code: int) -> None:
        """One recorded HTTP response, with the error rate guarded.

        Called once per attempt, including retried ones, because that is what
        the vendor counts: a retry is another request on their side, and its
        4xx or 5xx is another error response against the 5% their terms allow.
        Measuring only settled requests would understate the rate we are
        actually presenting them by up to MAX_RETRIES, which is the wrong
        direction to be wrong in - the penalty is a block, and a block arrives
        as a 403, the same status the IP allowlist returns.

        A retry storm therefore can fail the run. That is the intended
        outcome: continuing would only deepen a breach already in progress.
        ``requests_made`` tracks settled requests separately so metadata can
        show both figures.
        """
        with self._lock:
            # Two exclusions, both answers rather than errors:
            #
            # _TRANSPORT_FAILURE_STATUS - no response arrived at all, so the
            # vendor has nothing to count against its 5% error-response
            # allowance.
            #
            # NO_DATA_STATUS - the vendor's way of saying a month holds no
            # data yet. On the first days of a month every category of the
            # open month answers it, which against one month of real calls is
            # roughly 10% and would trip the 5% guard, failing every run
            # inside the lookback window.
            #
            # Both still count as calls against the daily cap, which is what
            # calls_made tracks.
            if status_code >= 400 and status_code not in (
                _TRANSPORT_FAILURE_STATUS,
                NO_DATA_STATUS,
            ):
                self.error_responses += 1
            if self.calls_made < self._min_calls_before_error_rate_check:
                return
            breached = self.error_rate > self._max_error_rate
        if breached:
            raise BudgetExceededError(
                f"{self.error_responses} of {self.calls_made} Nubimetrics "
                f"requests in this run returned an error "
                f"({self.error_rate:.1%}), above the "
                f"{self._max_error_rate:.0%} the vendor's terms allow. "
                f"Stopping so the account is not blocked for exceeding it. "
                f"Retried attempts count here because the vendor counts them."
            )

    def record_settled_request(self) -> None:
        """One logical request marked finished, however it turned out."""
        with self._lock:
            self.requests_made += 1


def build_headers(x_token: str, subscription_key: str) -> dict[str, str]:
    """The auth headers every call carries.

    Both credentials arrive as arguments and go straight into the returned
    mapping; neither is logged anywhere in this module.
    """
    return {
        _constants.X_TOKEN_HEADER: x_token,
        _constants.SUBSCRIPTION_KEY_HEADER: subscription_key,
    }


def describe_error(response: requests.Response) -> str:
    """A readable description of an error response.

    The vendor returns ``{"statusCode": n, "message": "..."}``; the gateway
    can also answer with plain text before the service is reached.
    """
    try:
        body = response.json()
    except ValueError:
        return response.text[:500]
    if isinstance(body, dict):
        message = body.get("message") or body.get("Message") or ""
        if message:
            return str(message)
    return str(body)[:500]


def request_with_retries(
    url: str,
    headers: dict[str, str],
    params: dict[str, Any],
    budget: RunBudget,
    logger: logging.Logger,
) -> requests.Response:
    """One GET, throttled, retried on 429 and 5xx, counted against the budget.

    Every Nubimetrics call goes through here, so the throttle and the budget
    guards cannot be bypassed.
    """
    response: Optional[requests.Response] = None
    for attempt in range(_constants.MAX_RETRIES):
        budget.reserve()
        throttle.claim_slot()
        try:
            response = requests.get(
                url,
                headers=headers,
                params=params,
                timeout=_constants.REQUEST_TIMEOUT_SECONDS,
            )
        except RETRYABLE_EXCEPTIONS as error:
            # No status code exists, so this is booked as an error attempt by
            # hand. The vendor counts the request either way.
            budget.record_attempt(_TRANSPORT_FAILURE_STATUS)
            if attempt == _constants.MAX_RETRIES - 1:
                logger.error(
                    f"Giving up on {redact_url(url)} after "
                    f"{_constants.MAX_RETRIES} attempts: "
                    f"{describe_transport_error(error)}"
                )
                budget.record_settled_request()
                # Not a bare re-raise: requests embeds the prepared URL in the
                # message, so the original would put SellerId into Dagster's
                # retained traceback even though the log line above is redacted.
                # Unchained for the same reason.
                raise NubimetricsRequestError(
                    f"Nubimetrics request to {redact_url(url)} failed after "
                    f"{_constants.MAX_RETRIES} attempts: "
                    f"{describe_transport_error(error)}"
                ) from None
            wait = retry_wait_seconds(attempt)
            logger.warning(
                f"Retrying {redact_url(url)} in {wait}s (attempt "
                f"{attempt + 2} of {_constants.MAX_RETRIES}) after a "
                f"transport failure: {describe_transport_error(error)}"
            )
            time.sleep(wait)
            continue
        except requests.exceptions.RequestException as error:
            # Everything requests can raise that is NOT worth another attempt -
            # InvalidURL, MissingSchema, TooManyRedirects. These used to escape
            # straight out of requests.get, and requests puts the prepared URL
            # inside the message, so SellerId reached Dagster's retained
            # exception logs. Re-raised through the same redaction as the
            # retryable path, and deliberately NOT chained: the original
            # exception's own message carries the unredacted URL, and a chained
            # traceback would print it.
            budget.record_attempt(_TRANSPORT_FAILURE_STATUS)
            budget.record_settled_request()
            raise NubimetricsRequestError(
                f"Nubimetrics request to {redact_url(url)} could not be sent: "
                f"{describe_transport_error(error)}"
            ) from None
        budget.record_attempt(response.status_code)

        if response.status_code == 403:
            # Raised rather than retried, and the allowlist is named first
            # because that is what a 403 has meant every time so far: the
            # gateway rejects the source IP before the vendor's service sees
            # the request at all.
            budget.record_settled_request()
            raise NubimetricsForbiddenError(
                f"Nubimetrics returned 403 Forbidden for {redact_url(url)} after "
                f"{budget.calls_made} call(s) in this run: "
                f"{describe_error(response)}. The vendor uses 403 for two "
                f"causes. First check the IP allowlist - the API requires a "
                f"fixed public source IP to be registered, and a "
                f"non-allowlisted address is refused at the gateway with "
                f"exactly this bare message. The other cause is the "
                f"{_constants.MAX_DAILY_API_CALLS}/day account limit, "
                f"which all five markets share; that is only plausible well "
                f"into a run, and this one has a budget of "
                f"{budget.max_calls} calls."
            )

        if (
            response.status_code in RETRYABLE_STATUS_CODES
            and _OUT_OF_RANGE_MARKER in describe_error(response).lower()
        ):
            # A 500 that will never succeed. Raised rather than retried, and
            # raised rather than returned empty: nothing in production can ask
            # for such a month - months_to_fetch derives them from the clock and
            # both are always in range - so reaching here means a caller
            # constructed a month by hand, which is a bug worth surfacing rather
            # than papering over with an empty result.
            budget.record_settled_request()
            raise NubimetricsMonthUnavailableError(
                f"Nubimetrics served no data for the requested month at "
                f"{redact_url(url)}: {describe_error(response)} The API serves "
                f"only the current and previous calendar month, so this month "
                f"is unfetchable and no retry will change that. Historical "
                f"months are only available through the vendor's frontend "
                f"CSV/Excel exports."
            )

        if response.status_code not in RETRYABLE_STATUS_CODES:
            budget.record_settled_request()
            return response

        if attempt == _constants.MAX_RETRIES - 1:
            logger.error(
                f"Giving up on {redact_url(url)} after {_constants.MAX_RETRIES} "
                f"attempts "
                f"(status {response.status_code}): "
                f"{describe_error(response)}"
            )
            break

        wait = retry_wait_seconds(attempt)
        logger.warning(
            f"Retrying {redact_url(url)} in {wait}s (attempt {attempt + 2} of "
            f"{_constants.MAX_RETRIES}, status {response.status_code})"
        )
        time.sleep(wait)

    assert response is not None
    budget.record_settled_request()
    return response


def retry_wait_seconds(attempt: int) -> int:
    """Seconds to wait before the next attempt.

    Plain exponential backoff: the vendor documents no Retry-After and sends
    no rate-limit headers, so there is nothing better to go on.
    """
    return min(2**attempt, _constants.MAX_RETRY_WAIT_SECONDS)


def raise_for_status(
    response: requests.Response, logger: logging.Logger
) -> None:
    """A decoded error description in the log, and a sanitized raise on 4xx/5xx.

    The path is logged, never ``response.url``: requests populates that with
    the prepared query string, which carries SellerId - a credential this
    module otherwise keeps out of logs, to the point of a custom __repr__ on
    SiteCredentials. Dagster run logs are retained and widely readable.

    ``response.raise_for_status()`` is deliberately not used. It builds an
    HTTPError whose message embeds ``response.url``, so redacting the log line
    and then letting that propagate would have left the credential in the
    retained traceback instead.
    """
    if response.status_code < 400:
        return
    description = describe_error(response)
    logger.error(
        f"Nubimetrics request to {redact_url(response.url)} failed with "
        f"status {response.status_code}: {description}"
    )
    raise NubimetricsStatusError(
        f"Nubimetrics returned {response.status_code} for "
        f"{redact_url(response.url)}: {description}"
    )


def describe_transport_error(error: BaseException) -> str:
    """A transport exception rendered without its embedded query string.

    requests puts the failing URL inside the message - a ConnectionError reads
    "Max retries exceeded with url: /...?SellerId=<credential>&..." - so
    interpolating the exception would undo redact_url on the very lines that
    call it. The type name is kept because it is the diagnostic value here.
    """
    return f"{type(error).__name__}: {redact_url(str(error))}"


def redact_url(url: Optional[str]) -> str:
    """A URL with its query string dropped.

    The query carries SellerId, SiteId, Date and CategoryId; only the first is
    sensitive, but the whole query goes rather than filtering key by key, so a
    parameter added later cannot leak by omission. The path alone identifies
    which endpoint failed, which is what a log line needs.
    """
    if not url:
        return "<unknown url>"
    return url.split("?", 1)[0]


def first_present(
    mapping: collections.abc.Mapping[str, Any], keys: tuple[str, ...]
) -> Optional[Any]:
    """The value of the first key present in ``mapping``, else None.

    Public because _api reads the entitlement response with the same
    casing-tolerance trick. One copy, so the two mechanisms that have to stay
    consistent cannot drift apart.
    """
    for key in keys:
        if key in mapping:
            return mapping[key]
    return None


def _as_bool(value: Any) -> Optional[bool]:
    """A JSON or header value read as a boolean, or None if unreadable.

    Headers arrive as strings, so "true" has to count as True.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in ("true", "1"):
            return True
        if lowered in ("false", "0"):
            return False
    return None


def extract_page(response: requests.Response) -> Page:
    """The records on one page, the next page's token, and the more-flag.

    Written to accept either response shape the vendor's documentation
    implies, because the two halves of it disagree: the notes say to page on a
    ``hasMoreResults`` value, while the only sample response shown is a bare
    JSON array, which leaves no room for one. So an array body is read as the
    records with the token taken from the headers, and an object body is read
    as an envelope. When ``hasMoreResults`` says there are no more pages, the
    token is dropped even if one was sent.

    Raises NubimetricsProtocolError for a body that cannot be parsed, or that
    parses to neither an array nor an object. Returning an empty page instead
    made a malformed 200 indistinguishable from a genuinely empty first page, so
    a gateway serving an HTML error under a 200 became a successful empty load -
    and on the first page nothing downstream could tell. Raising lets the caller
    fail the market instead of silently dropping its data.
    """
    try:
        body = response.json()
    except ValueError as error:
        raise NubimetricsProtocolError(
            f"Nubimetrics returned a 200 whose body is not JSON at "
            f"{redact_url(response.url)}: {response.text[:200]!r}"
        ) from error

    # response.headers, not dict(response.headers): requests' mapping is
    # case-insensitive and a plain dict is not, so copying it would make the
    # lookups below depend on the exact casing the vendor happens to send.
    header_token = first_present(response.headers, _CONTINUATION_TOKEN_HEADERS)
    header_has_more = _as_bool(
        first_present(response.headers, _HAS_MORE_HEADERS)
    )

    if isinstance(body, list):
        records = [item for item in body if isinstance(item, dict)]
        token = header_token
        has_more = header_has_more
    elif isinstance(body, dict):
        raw_records = first_present(body, RECORD_LIST_KEYS)
        if not isinstance(raw_records, list):
            # An object carrying none of the recognized record keys - a gateway
            # error envelope, or the vendor renaming `results`. Treating it as
            # an empty page ended pagination normally and reported a successful
            # empty load, which is the silent data loss this exception exists
            # to prevent.
            raise NubimetricsProtocolError(
                f"Nubimetrics returned a 200 whose body has none of the "
                f"expected record keys {RECORD_LIST_KEYS} at "
                f"{redact_url(response.url)}. Keys present: "
                f"{sorted(body)[:20]}."
            )
        records = [item for item in raw_records if isinstance(item, dict)]
        # The body wins over the headers when it carries either value.
        body_token = first_present(body, _CONTINUATION_TOKEN_KEYS)
        token = body_token if body_token is not None else header_token
        body_has_more = _as_bool(first_present(body, _HAS_MORE_KEYS))
        has_more = (
            body_has_more if body_has_more is not None else (header_has_more)
        )
    else:
        raise NubimetricsProtocolError(
            f"Nubimetrics returned a 200 whose body is a "
            f"{type(body).__name__}, not an array or an object, at "
            f"{redact_url(response.url)}: {response.text[:200]!r}"
        )

    if has_more is False:
        # The vendor says this was the last page, so a token it may still have
        # sent is meaningless.
        return Page(records, None, False)
    if not isinstance(token, str) or not token.strip():
        return Page(records, None, has_more)
    return Page(records, token, has_more)
