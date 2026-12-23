"""Northbeam orders export assets."""

import datetime
import email.utils
import hashlib
import http
import json
import tempfile
import time
import types
import urllib.parse
from collections.abc import Iterator
from typing import IO, Any, Final

import requests

import dagster
from sharkninja.common import snowflake
from sharkninja.northbeam import _constants, _snowflake

# /orders upserts on order_id, so a retry after a lost response is safe.
# Other RequestException errors, such as an invalid URL, fail every attempt.
_RETRYABLE_EXCEPTIONS: Final = (
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
    requests.exceptions.ChunkedEncodingError,
)
# Keeps a gateway's HTML error page out of the run log.
_MAX_LOGGED_BODY_CHARACTERS: Final = 500
_EPOCH: Final = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)


class OrdersConfig(dagster.Config):
    """Run options. Set max_orders for a sample run of the newest orders."""

    max_orders: int | None = None


@dagster.asset(
    name="d2c_united_states_orders",
    group_name=_constants.GROUP_NAME,
    compute_kind=_constants.COMPUTE_KIND,
    required_resource_keys={"snowflake"},
    pool=_constants.POOL,
)
def orders(
    context: dagster.AssetExecutionContext,
    config: OrdersConfig,
) -> dagster.MaterializeResult:
    """D2C United States orders in Northbeam, sent when the share changes
    them."""
    if config.max_orders is not None and config.max_orders < 1:
        raise dagster.Failure(
            description=f"max_orders must be 1 or more, not {config.max_orders}."
        )
    url = _build_orders_url()
    headers = _build_headers()
    high_watermark = _read_high_watermark(context, _destination(url, headers))
    modified_after = _modified_after(high_watermark)
    context.log.info(
        "Sending orders modified at or after %s to Northbeam, max_orders=%s",
        modified_after.isoformat(),
        config.max_orders,
    )
    is_sample = config.max_orders is not None
    # A first run posts for hours, longer than Snowflake's result links and
    # sessions last. The spool outlives the connection in its own block.
    with tempfile.TemporaryFile() as spool:
        download = _download_orders(
            context, spool, modified_after, config.max_orders
        )
        progress = _Progress(context.log, download)
        # One session reuses one TLS connection for all batches.
        with progress, requests.Session() as session:
            for batch, batch_watermark in _iter_order_batches(
                download.batches
            ):
                _assert_orders_have_required_fields(batch)
                _assert_country_codes_are_mapped(batch)
                _assert_product_ids_are_unique(batch)
                _post_orders(context, session, url, headers, batch)
                progress.add(len(batch))
                # A sample skips older changes, so it must not move the mark.
                if not is_sample and (
                    high_watermark is None or batch_watermark > high_watermark
                ):
                    high_watermark = batch_watermark
    metadata: dict[str, Any] = {
        "orders_sent": progress.orders_sent,
        "batches_sent": progress.batches_sent,
        "modified_after": modified_after.isoformat(),
        "orders_per_request": _constants.ORDERS_PER_REQUEST,
        "sample_run": is_sample,
        _constants.DESTINATION_KEY: _destination(url, headers),
    }
    if high_watermark is not None:
        metadata[_constants.HIGH_WATERMARK_KEY] = high_watermark.isoformat()
    return dagster.MaterializeResult(metadata=metadata)


def _read_high_watermark(
    context: dagster.AssetExecutionContext, destination: str
) -> datetime.datetime | None:
    """The newest modified_at that an earlier run sent to the destination."""
    event = context.instance.get_latest_materialization_event(
        context.asset_key
    )
    if event is None or event.asset_materialization is None:
        return None
    metadata = event.asset_materialization.metadata
    entry = metadata.get(_constants.HIGH_WATERMARK_KEY)
    if entry is None:
        return None
    stored = metadata.get(_constants.DESTINATION_KEY)
    if stored is None or str(stored.value) != destination:
        context.log.warning(
            "The stored watermark is for %s, not %s, so the run sends all "
            "orders",
            None if stored is None else stored.value,
            destination,
        )
        return None
    # The value goes into the SQL text, so it must parse as a timestamp.
    return datetime.datetime.fromisoformat(str(entry.value))


def _destination(url: str, headers: dict[str, str]) -> str:
    """The Northbeam host and client of a run, with the client id hashed."""
    host = urllib.parse.urlsplit(url).hostname or url
    client = hashlib.sha256(headers["Data-Client-ID"].encode("utf-8"))
    return f"{host} (client {client.hexdigest()[:12]})"


def _modified_after(
    high_watermark: datetime.datetime | None,
) -> datetime.datetime:
    """The lower modified_at bound of a run. A first run sends all orders."""
    if high_watermark is None:
        return _EPOCH
    return high_watermark - _constants.MODIFIED_AT_OVERLAP


def _download_orders(
    context: dagster.AssetExecutionContext,
    spool: IO[bytes],
    modified_after: datetime.datetime,
    max_orders: int | None,
) -> snowflake.SpooledRows:
    """The orders changed at or after a time, downloaded in full to the spool
    before the Snowflake connection closes."""
    with context.resources.snowflake.get_connection() as connection:
        download = _snowflake.Client(context.log, connection).stream_orders(
            spool, modified_after, max_orders
        )
    return download


class _Progress:
    """The orders that a run sent. The run log shows them against the total,
    at most once in each interval."""

    def __init__(
        self,
        logger: dagster.DagsterLogManager,
        download: snowflake.SpooledRows,
    ) -> None:
        self.orders_sent = 0
        self.batches_sent = 0
        self._logger = logger
        self._total_orders = download.row_count
        self._total_batches = download.batch_count
        self._started = time.monotonic()
        self._logged = self._started

    def __enter__(self) -> "_Progress":
        """Logs the number of orders to send."""
        self._logger.info(
            "Found %d orders to send in %d batches",
            self._total_orders,
            self._total_batches,
        )
        return self

    def __exit__(
        self,
        error_type: type[BaseException] | None,
        _error: BaseException | None,
        _traceback: types.TracebackType | None,
    ) -> None:
        """Logs the orders sent, or the orders not sent when the run fails."""
        if error_type is None:
            self._logger.info(
                "Upserted %d orders in %d batches in %s",
                self.orders_sent,
                self.batches_sent,
                self._elapsed(),
            )
            return
        self._logger.warning(
            "Stopped after %d of %d orders. %d orders were not sent",
            self.orders_sent,
            self._total_orders,
            self._total_orders - self.orders_sent,
        )

    def add(self, count: int) -> None:
        """Counts a sent batch. The progress goes to the run log when the
        interval has passed."""
        self.orders_sent += count
        self.batches_sent += 1
        now = time.monotonic()
        remaining = self._total_orders - self.orders_sent
        # After the last batch, the summary at the end shows the totals.
        if (
            remaining == 0
            or now - self._logged < _constants.PROGRESS_LOG_INTERVAL_SECONDS
        ):
            return
        self._logged = now
        self._logger.info(
            "Sent %d of %d orders (%.1f%%). %d remaining, about %s left",
            self.orders_sent,
            self._total_orders,
            100 * self.orders_sent / self._total_orders,
            remaining,
            datetime.timedelta(
                seconds=round(
                    (now - self._started) * remaining / self.orders_sent
                )
            ),
        )

    def _elapsed(self) -> datetime.timedelta:
        """The time since the run started to send, to the second."""
        return datetime.timedelta(
            seconds=round(time.monotonic() - self._started)
        )


def _iter_order_batches(
    row_batches: Iterator[list[Any]],
) -> Iterator[tuple[list[dict[str, Any]], datetime.datetime]]:
    """Batches of order payloads, each with its newest modified_at."""
    for rows in row_batches:
        # Fixed-width UTC text sorts in time order.
        yield (
            [json.loads(row[0]) for row in rows],
            datetime.datetime.fromisoformat(max(row[1] for row in rows)),
        )


def _assert_country_codes_are_mapped(
    batch: list[dict[str, Any]],
) -> None:
    """Raises when a shipping country code is not one that the query maps.

    Northbeam rejects the whole batch for one bad code, so this names the code.
    """
    unmapped = set()
    for order in batch:
        address = order.get("customer_shipping_address")
        if not address:
            continue
        country_code = str(address.get("country_code", ""))
        if country_code not in _constants.COUNTRY_CODES:
            unmapped.add(country_code)
    if unmapped:
        raise dagster.Failure(
            description=(
                "Shipping country codes without an alpha-3 mapping: "
                f"{sorted(unmapped)}. Add them to the mapping in "
                f"{_constants.ORDERS_QUERY}.sql and to COUNTRY_CODES."
            )
        )


def _assert_orders_have_required_fields(
    batch: list[dict[str, Any]],
) -> None:
    """Raises when an order, a product or a refund lacks a field that the
    contract requires."""
    missing: dict[Any, list[str]] = {}
    for order in batch:
        fields = _missing_fields(order, _constants.REQUIRED_FIELDS)
        for product in order.get("products") or []:
            fields += [
                f"products.{field}"
                for field in _missing_fields(
                    product, _constants.REQUIRED_PRODUCT_FIELDS
                )
            ]
        for refund in order.get("refunds") or []:
            fields += [
                f"refunds.{field}"
                for field in _missing_fields(
                    refund, _constants.REQUIRED_REFUND_FIELDS
                )
            ]
        # An order may leave out the address, but not a field of one it sends.
        if order.get("customer_shipping_address") is not None:
            fields += [
                f"customer_shipping_address.{field}"
                for field in _missing_fields(
                    order["customer_shipping_address"],
                    _constants.REQUIRED_ADDRESS_FIELDS,
                )
            ]
        if fields:
            missing[order.get("order_id")] = sorted(set(fields))
    if missing:
        raise dagster.Failure(
            description=(
                f"Orders without required fields: {missing}. Northbeam "
                "requires them on each order."
            )
        )


def _missing_fields(
    item: dict[str, Any], required: tuple[str, ...]
) -> list[str]:
    """The required fields that an item leaves out or leaves empty."""
    return [field for field in required if item.get(field) in (None, "", [])]


def _assert_product_ids_are_unique(
    batch: list[dict[str, Any]],
) -> None:
    """Raises when an order repeats a product id.

    Northbeam rejects a whole batch for a repeated id in ``refunds``, so this
    names the order.
    """
    for order in batch:
        for field, id_key in (("products", "id"), ("refunds", "product_id")):
            identifiers = [
                entry.get(id_key) for entry in order.get(field) or []
            ]
            if len(identifiers) != len(set(identifiers)):
                raise dagster.Failure(
                    description=(
                        f"Order {order.get('order_id')} repeats a product id "
                        f"in {field}; Northbeam rejects duplicate ids."
                    )
                )


def _post_orders(
    context: dagster.AssetExecutionContext,
    session: requests.Session,
    url: str,
    headers: dict[str, str],
    batch: list[dict[str, Any]],
) -> None:
    """Upserts one batch, retrying only the failures that clear on their
    own."""
    backoff_seconds = _constants.INITIAL_BACKOFF_SECONDS
    failure = ""
    for attempt in range(1, _constants.MAX_ATTEMPTS_PER_BATCH + 1):
        wait_seconds = backoff_seconds
        try:
            response = session.post(
                url,
                headers=headers,
                json=batch,
                timeout=_constants.REQUEST_TIMEOUT_SECONDS,
                # A followed redirect can turn the POST into a GET.
                allow_redirects=False,
            )
        except _RETRYABLE_EXCEPTIONS as error:
            failure = f"transport failure ({type(error).__name__})"
        else:
            # Northbeam documents only 200 as an upsert.
            if response.status_code == http.HTTPStatus.OK:
                return
            failure = (
                f"HTTP {response.status_code}: "
                f"{response.text[:_MAX_LOGGED_BODY_CHARACTERS]}"
            )
            if response.status_code not in _constants.RETRYABLE_STATUS_CODES:
                raise dagster.Failure(
                    description=(
                        f"Northbeam rejected a batch of {len(batch)} "
                        f"orders: {failure}"
                    )
                )
            wait_seconds = _retry_wait_seconds(response, backoff_seconds)
        if attempt == _constants.MAX_ATTEMPTS_PER_BATCH:
            break
        context.log.warning(
            "Batch of %d orders failed on attempt %d of %d (%s); "
            "retrying in %.1f seconds",
            len(batch),
            attempt,
            _constants.MAX_ATTEMPTS_PER_BATCH,
            failure,
            wait_seconds,
        )
        time.sleep(wait_seconds)
        backoff_seconds = min(
            backoff_seconds * 2, _constants.MAX_BACKOFF_SECONDS
        )
    raise dagster.Failure(
        description=(
            f"No 200 response for a batch of {len(batch)} orders after "
            f"{_constants.MAX_ATTEMPTS_PER_BATCH} attempts: {failure}"
        )
    )


def _retry_wait_seconds(
    response: requests.Response, backoff_seconds: float
) -> float:
    """The wait before the next attempt after a retryable status."""
    retry_after = _retry_after_seconds(response)
    if retry_after is not None:
        return retry_after
    # A 429 without a usable Retry-After waits the full rate window.
    if response.status_code == http.HTTPStatus.TOO_MANY_REQUESTS:
        return _constants.RATE_LIMIT_WINDOW_SECONDS
    return backoff_seconds


def _retry_after_seconds(response: requests.Response) -> float | None:
    """The delay in a usable ``Retry-After`` header, or ``None`` without one."""
    header = response.headers.get("Retry-After", "").strip()
    # RFC 9110 allows digits or an HTTP-date. A sign, an exponent or NaN is
    # unusable.
    if header.isascii() and header.isdigit():
        try:
            seconds: float | None = int(header)
        except ValueError:
            return None
    else:
        seconds = _seconds_until_http_date(header)
    if seconds is None or seconds > _constants.MAX_RETRY_AFTER_SECONDS:
        return None
    return float(seconds)


def _seconds_until_http_date(header: str) -> float | None:
    """The seconds from now until an HTTP-date, or ``None`` for other text.

    A date in the past gives 0, so the next attempt starts at once.
    """
    try:
        moment = email.utils.parsedate_to_datetime(header)
    except (TypeError, ValueError):
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=datetime.UTC)
    now = datetime.datetime.now(datetime.UTC)
    return max((moment - now).total_seconds(), 0.0)


def _build_orders_url() -> str:
    """The absolute URL of Northbeam's orders endpoint for this deployment."""
    base_url = dagster.EnvVar(_constants.BASE_URL_ENV_VAR).get_value()
    if not base_url:
        raise dagster.Failure(
            description=(
                f"{_constants.BASE_URL_ENV_VAR} is unset, so there is no "
                "Northbeam host to export to."
            )
        )
    return f"{base_url.rstrip('/')}/{_constants.ORDERS_PATH}"


def _build_headers() -> dict[str, str]:
    """Authentication and content headers for the orders endpoint."""
    api_key = dagster.EnvVar(_constants.API_KEY_ENV_VAR).get_value()
    client_id = dagster.EnvVar(_constants.DATA_CLIENT_ID_ENV_VAR).get_value()
    unset = [
        name
        for name, value in (
            (_constants.API_KEY_ENV_VAR, api_key),
            (_constants.DATA_CLIENT_ID_ENV_VAR, client_id),
        )
        if not value
    ]
    if unset:
        raise dagster.Failure(
            description=f"Northbeam credentials are unset: {sorted(unset)}"
        )
    return {
        "Authorization": str(api_key),
        "Data-Client-ID": str(client_id),
        "Content-Type": "application/json",
    }
