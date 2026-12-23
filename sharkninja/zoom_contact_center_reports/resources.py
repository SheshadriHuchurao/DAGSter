"""Resource definitions and API utilities for Zoom Contact Center ingestion."""

# deactivating this pylint check because at some point in future the older code will be deprecated
# pylint: disable=duplicate-code

import base64
import time
from datetime import datetime
from typing import Any, Callable, Generator

import pydantic
import requests

import dagster
from sharkninja.zoom_contact_center_reports.constants import (
    BASE_URL,
    END_POINTS,
)


class ZoomContactCenterResource(dagster.ConfigurableResource):
    """A Zoom API resource.

    Attributes:
        headers
        logger
    """

    account_id: str
    client_id: str
    client_secret: str
    _logger: dagster.DagsterLogManager = pydantic.PrivateAttr()
    _token: str = pydantic.PrivateAttr()
    _token_timestamp: float = pydantic.PrivateAttr()
    _backoff_seconds: float = pydantic.PrivateAttr(default=2.0)

    def _encode_credentials(self) -> str:
        """Encode the client ID and secret for Basic auth."""
        concatenated = f"{self.client_id}:{self.client_secret}"
        bytes_array = concatenated.encode()
        b64_bytes_array = base64.b64encode(bytes_array)
        return b64_bytes_array.decode()

    def _generate_token(self) -> str:
        """Create a Zoom access token using account credentials flow."""
        self._token_timestamp = time.monotonic()
        encoded_credentials = self._encode_credentials()
        payload = {
            "grant_type": "account_credentials",
            "account_id": self.account_id,
        }
        the_headers = {
            "Host": "zoom.us",
            "Authorization": f"Basic {encoded_credentials}",
        }
        response = requests.post(
            "https://zoom.us/oauth/token",
            params=payload,
            headers=the_headers,
            timeout=300,
        )
        response.raise_for_status()
        return response.json()["access_token"]

    def setup_for_execution(
        self, context: dagster.InitResourceContext
    ) -> None:
        """Generate an access token before execution."""
        assert context.log
        self._logger = context.log
        self._token = self._generate_token()

    @property
    def headers(self) -> dict[str, str]:
        """Headers with a valid Zoom access token."""
        if time.monotonic() - self._token_timestamp > 60 * 60 * 0.9:
            self._logger.debug("Refreshing Zoom access token")
            self._token = self._generate_token()
        return {
            "Accept": "application/json",
            "Authorization": f"Bearer {self._token}",
        }

    def _parse_retry_after(self, retry_after: str) -> float:
        """Parse Retry-After header which can be either seconds or an HTTP-date.
        Args:
            retry_after: The Retry-After header value
            (either a number of seconds or ISO 8601 datetime)
        Returns:
            The number of seconds to wait
        """
        try:
            result = float(retry_after)
            self._logger.debug(
                f"Parsed Retry-After '{retry_after}' as numeric: {result}s"
            )
            return result
        except ValueError:
            pass

        try:
            retry_time = datetime.fromisoformat(
                retry_after.replace("Z", "+00:00")
            )
            now = datetime.now(retry_time.tzinfo)
            delta_seconds = (retry_time - now).total_seconds()
            # Return at least 0 if the time is in the past
            result = max(0.0, delta_seconds)
            self._logger.debug(
                f"Retry-After '{retry_after}', larger of delta seconds or 0: {result}s"
                f"(up until now: {retry_time.isoformat()})"
            )
            return result
        except (ValueError, AttributeError):
            # If both parsing attempts fail, return 0 and let the caller use backoff
            self._logger.warning(
                f"Failed to parse Retry-After '{retry_after}', will use backoff"
            )
            return 0.0

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def _get_with_rate_limit_retry(
        self,
        url: str,
        params: dict[str, Any],
        log_context: str,
        max_retries: int = 5,
        on_rate_limit: Callable[[dict[str, Any]], None] | None = None,
    ) -> requests.Response:
        """Perform a GET request with retry handling for rate limits,
        5xx errors, and connection issues."""
        response: requests.Response | None = None
        backoff = self._backoff_seconds
        for attempt in range(1, max_retries + 1):
            try:
                response = requests.get(
                    url, params=params, headers=self.headers, timeout=300
                )

                # Retry on rate limit (429)
                if response.status_code == 429:
                    if attempt == max_retries:
                        response.raise_for_status()
                    retry_after = response.headers.get("Retry-After")
                    sleep_s = (
                        self._parse_retry_after(retry_after)
                        if retry_after
                        else backoff
                    )
                    # Use backoff if parsing failed (returned 0)
                    if sleep_s == 0.0:
                        sleep_s = backoff
                    self._logger.warning(
                        f"{log_context} rate limit (attempt {attempt}/{max_retries}); "
                        f"sleeping {sleep_s}s"
                    )
                    time.sleep(sleep_s)
                    next_backoff = min(backoff * 2.0, 60.0)
                    self._logger.debug(f"Backoff increased to {next_backoff}s")
                    if on_rate_limit:
                        on_rate_limit(params)
                    backoff = next_backoff
                    self._backoff_seconds = backoff
                    continue

                # Retry on server errors (5xx)
                if response.status_code >= 500:
                    if attempt == max_retries:
                        response.raise_for_status()
                    sleep_s = backoff
                    self._logger.warning(
                        f"{log_context} server error {response.status_code} "
                        f"(attempt {attempt}/{max_retries}); sleeping {sleep_s}s"
                    )
                    time.sleep(sleep_s)
                    backoff = min(backoff * 2.0, 60.0)
                    self._backoff_seconds = backoff
                    continue

                response.raise_for_status()
                self._backoff_seconds = 2.0
                return response
            except (
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout,
            ) as e:
                if attempt == max_retries:
                    self._logger.error(
                        f"{log_context} connection failed after {max_retries} attempts"
                    )
                    raise
                sleep_s = backoff
                self._logger.warning(
                    f"{log_context} connection error (attempt {attempt}/{max_retries}): "
                    f"{type(e).__name__}; sleeping {sleep_s}s"
                )
                time.sleep(sleep_s)
                backoff = min(backoff * 2.0, 60.0)
                self._backoff_seconds = backoff
                continue

        assert response is not None
        response.raise_for_status()
        return response

    def _iter_historical_pages(
        self,
        start_date: str,
        end_date: str,
        page_size: int,
        endpoint_key: str,
        page_context: str,
        dataset_label: str,
    ) -> Generator[dict[str, Any], None, None]:
        """Yield historical pages one at a time for a given endpoint."""
        params: dict[str, Any] = {
            "from": start_date,
            "to": end_date,
            "page_size": page_size,
        }
        endpoint = END_POINTS[endpoint_key]
        url = f"{BASE_URL}/{endpoint}"
        next_page_token = ""
        page = 1

        while True:
            if next_page_token:
                params["next_page_token"] = next_page_token
            elif "next_page_token" in params:
                params.pop("next_page_token")

            self._logger.info(f"GET {url}, params={params}")
            response = self._get_with_rate_limit_retry(
                url,
                params,
                f"{page_context} {page}",
                on_rate_limit=self._reduce_page_size_on_throttle,
            )

            self._log_rate_limit_headers(response)

            payload = response.json()

            next_page_token = payload.get("next_page_token", "")
            self._logger.info(
                f"Fetched {dataset_label} page {page} "
                f"(next_page_token_present={bool(next_page_token)})"
            )

            yield payload

            page += 1

            if not next_page_token:
                break

        self._logger.info(f"Total {dataset_label} pages fetched: {page - 1}")

    def iter_historical_engagement_pages(
        self, start_date: str, end_date: str, page_size: int = 30
    ) -> Generator[dict[str, Any], None, None]:
        """Yield historical engagement pages one at a time for the date range."""
        return self._iter_historical_pages(
            start_date=start_date,
            end_date=end_date,
            page_size=page_size,
            endpoint_key="historical_engagement",
            page_context="Zoom API request for page",
            dataset_label="engagement dataset",
        )

    def iter_historical_agent_timecard_pages(
        self, start_date: str, end_date: str, page_size: int = 30
    ) -> Generator[dict[str, Any], None, None]:
        """Yield historical agent timecard pages one at a time."""
        return self._iter_historical_pages(
            start_date=start_date,
            end_date=end_date,
            page_size=page_size,
            endpoint_key="agent_timecard",
            page_context="Zoom API request for agent timecard page",
            dataset_label="agent timecard dataset",
        )

    def _log_rate_limit_headers(self, response: requests.Response) -> None:
        """Log rate limit information from response headers."""
        header_rate_limit = response.headers.get("X-RateLimit-Limit")
        header_rate_remaining = response.headers.get("X-RateLimit-Remaining")
        header_retry_after = response.headers.get("Retry-After")

        self._logger.debug(
            f"From Response header, Rate limit info: limit={header_rate_limit}, "
            f"remaining={header_rate_remaining}, retry after={header_retry_after}"
        )

    @staticmethod
    def _reduce_page_size_on_throttle(params: dict[str, Any]) -> None:
        """Reduce page_size when throttled to ease pressure on the API."""
        if params.get("next_page_token"):
            return
        # only runs for the first page if page size is > 300 and if a 429 is encountered
        if params.get("page_size", 300) > 100:
            params["page_size"] = 100


@dagster.definitions
def resources():
    """Return Dagster Definitions with Zoom Contact Center resource."""
    return dagster.Definitions(
        resources={
            "zoom_contact_center_resource": ZoomContactCenterResource(
                account_id=dagster.EnvVar("ZOOM_ACCOUNT_ID"),
                client_id=dagster.EnvVar("ZOOM_CLIENT_ID"),
                client_secret=dagster.EnvVar("ZOOM_CLIENT_SECRET"),
            )
        }
    )
