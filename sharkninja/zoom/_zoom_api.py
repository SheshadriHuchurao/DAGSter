"""This module is for fetching data from Zoom Contact Center API."""

import asyncio
import base64
import datetime
import random
import string
import time
from collections.abc import Iterator
from typing import Any, Final, NamedTuple, Optional, Self, Union

import aiohttp
import pydantic
import requests

import dagster
from sharkninja.zoom import _constants

CODE: Final = "code"
TRANSCRIPT: Final = "transcript"
RECORDING_ENDPOINT: Final = "/contact_center/recordings"
_BASE_URL: Final = "https://api.zoom.us"
_VERSION: Final = "/v2"
_TIME_LIMIT: Final = 300
_SECONDS_PER_HOUR: Final = 60**2
_TIMESTAMP_FORMAT: Final = "%Y-%m-%dT%H:%M:%SZ"


class Resource(dagster.ConfigurableResource):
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

    def setup_for_execution(
        self, context: dagster.InitResourceContext
    ) -> None:
        """Generates an API token."""
        assert context.log
        self._logger = context.log
        self._token = self._generate_token()

    @property
    def headers(self) -> dict[str, str]:
        """Headers needed for Zoom API requests."""
        # The token expires after an hour.
        if time.monotonic() - self._token_timestamp > _SECONDS_PER_HOUR * 0.9:
            self._logger.debug(
                "Zoom API token nearing expiration. Refreshing."
            )
            self._token = self._generate_token()
        return {
            "Accept": "application/json",
            "Authorization": f"Bearer {self._token}",
        }

    @property
    def logger(self) -> dagster.DagsterLogManager:
        """A logger."""
        return self._logger

    def refresh_token(self) -> None:
        """Force refresh of the Zoom API access token."""
        self._logger.info("Forcing Zoom API token refresh")
        self._token = self._generate_token()

    def _generate_token(self) -> str:
        """Generates a Zoom access token."""
        self._logger.debug("Generating Zoom API access token")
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
            timeout=_TIME_LIMIT,
        )
        # The configuration jobs share one cron, so several of these
        # requests are in flight at once. Without this, a throttled or
        # rejected token request surfaces as `KeyError: 'access_token'`
        # while initializing the resource, which names nothing about
        # Zoom.
        if not response.ok:
            raise requests.HTTPError(
                f"Zoom returned {response.status_code} for an access "
                f"token: {response.text}",
                response=response,
            )
        json_response = response.json()
        if "access_token" not in json_response:
            raise requests.HTTPError(
                "Zoom returned no access token: " f"{sorted(json_response)}",
                response=response,
            )
        self._logger.debug("Zoom API access token generated")
        return json_response["access_token"]

    def _encode_credentials(self) -> str:
        """Encodes the Zoom client ID and client secret in Base64 format."""
        concatenated = f"{self.client_id}:{self.client_secret}"
        bytes_array = concatenated.encode()
        b64_bytes_array = base64.b64encode(bytes_array)
        return b64_bytes_array.decode()


class TryAgainError(Exception):
    """Raised if a request should be tried again later."""


class TimeRange(NamedTuple):
    """A time range."""

    start: datetime.datetime
    end: datetime.datetime

    @classmethod
    def for_day(
        cls,
        day: str,
    ) -> Self:
        """Creates a time range representing a full day."""
        assert len(day) == 10
        assert day.count("-") == 2
        tz_unaware_start = datetime.datetime.fromisoformat(day)
        start = tz_unaware_start.replace(tzinfo=datetime.timezone.utc)
        end = start + datetime.timedelta(days=1)
        return cls(start, end)


class ResultSetRequest(NamedTuple):
    """A request for a result set.

    Attributes:
        endpoint: The Zoom API endpoint to query.
        array_key: The key in the JSON response whose value is an array of
            records.
        page_size: The number of records per page.
        time_range: The time range for which to collect data.
        time_parameter_prefix: A prefix for the time parameters in the API
            request. For example, if the prefix were "end_time_", the parameters
            would be "end_time_from" and "end_time_to".
        additional_query_arguments: Additional query arguments to include in
            the request.
    """

    endpoint: str
    array_key: str
    page_size: _constants.MaxPageSize = _constants.MaxPageSize.HEAVY
    time_range: Optional[TimeRange] = None
    time_parameter_prefix: str = ""
    additional_query_arguments: Optional[dict[str, Union[int, str]]] = None


class SerialClient:
    """A serial Zoom API client.

    Methods:
        get_result_set
        combine_smaller_result_sets
    """

    _RESULT_SET_CAPS: Final = (10_000, 10_200)
    _NEXT_PAGE_TOKEN: Final = "next_page_token"
    _MAX_RETRIES: Final = 2
    _WAIT_TIME: Final = 30
    _EMPTY_INTERVAL: Final = datetime.timedelta(0)

    def __init__(self, resource: Resource) -> None:
        self._logger = resource.logger
        self._session = requests.Session()
        self._session.headers.update(resource.headers)

    def get_result_set(
        self,
        request: ResultSetRequest,
    ) -> list[dict[str, Any]]:
        """Gets a result set, paginating as necessary."""
        query_arguments = _assemble_query_arguments(request)
        records = []
        total_records: Optional[int] = None
        while True:
            json_response = self._get(request.endpoint, query_arguments)
            # The recording endpoint does not provide the total number
            # of records.
            if (
                request.endpoint != RECORDING_ENDPOINT
                and total_records is None
            ):
                total_records = json_response.get(_constants.TOTAL_RECORDS, 0)
                if total_records is None:
                    # The interactions endpoint returns `None` instead
                    # of `0` if there are 0 records.
                    total_records = 0
                self._logger.info(f"Total records: {total_records:,}")
                # Some Zoom API endpoints have an undocumented* cap of
                # 10,000 records in each result set. If more than 10,000
                # records exist within a time range, the Zoom API
                # endpoint may return only 10,000. Thus records are
                # never collected.
                #
                # One way to avoid hitting that cap is to divide the
                # time range into chunks. If the error below is raised,
                # a SharkNinja engineer should consider altering the
                # code, so the time range is divided into smaller
                # chunks.
                #
                # If this error is raised frequently, we may want to
                # invest in a more sophisticated approach. We could
                # construct code to automatically divide a time range
                # into smaller chunks when needed.
                #
                #
                # *The 10,000-record cap is mentioned in the
                # documentation for one endpoint
                # <https://developers.zoom.us/docs/api/contact-center/#tag/address-books/GET/contact_center/address_books/{addressBookId}/contacts>.
                if total_records in self._RESULT_SET_CAPS:
                    raise RuntimeError(
                        "The result set allegedly contains "
                        f"{total_records:,} records."
                    )
            page_records = json_response.get(request.array_key, [])
            records.extend(page_records)
            self._logger.debug(
                f"Number of records collected: {len(records):,}"
            )
            if next_page_token := json_response[self._NEXT_PAGE_TOKEN]:
                query_arguments[self._NEXT_PAGE_TOKEN] = next_page_token
            else:
                break
        if total_records is not None and len(records) != total_records:
            message = (
                f"The API declares that there are {total_records:,} records, "
                f"but {len(records):,} records have been collected."
            )
            if len(records) > 0.9 * total_records:
                # For 2024-10-13, the agent-status endpoint returns two
                # more records than it declares exist. The reason is
                # unknown. There are no duplicates.
                #
                # For an hour in 2024-10-22, the agent-status endpoint
                # returns one less record than it declares exist.
                # Clearly, there is a bug in the Zoom API. Hence we
                # multiply `total_records` by a number smaller than one.
                self._logger.warning(message)
            else:
                # We are concerned about our software collecting
                # substantially fewer records than the Zoom API declares
                # exist.
                raise RuntimeError(message)
        if len(records) in self._RESULT_SET_CAPS:
            raise RuntimeError(
                f"The result set contains {len(records):,} records."
            )
        return records

    def combine_smaller_result_sets(
        self,
        request: ResultSetRequest,
        interval: datetime.timedelta = datetime.timedelta(hours=1),
    ) -> list[dict[str, Any]]:
        """Combines smaller result sets in the requested range."""
        combined = []
        for smaller_result_set in self._get_smaller_result_sets(
            request, interval
        ):
            combined.extend(smaller_result_set)
        self._logger.info(f"Total combined records: {len(combined):,}")
        return combined

    def _get_smaller_result_sets(
        self,
        request: ResultSetRequest,
        interval: datetime.timedelta,
    ) -> Iterator[list[dict[str, Any]]]:
        """Yields a result set for each hour in the requested range.

        The purpose of this method is to circumvent bugs in the Zoom API
        which prevent the collection of a full day's data in a single
        result set.
        """
        assert request.time_range
        difference = request.time_range.end - request.time_range.start
        assert difference > self._EMPTY_INTERVAL
        assert difference % interval == self._EMPTY_INTERVAL
        start = request.time_range.start
        while start < request.time_range.end:
            end = start + interval
            self._logger.debug(f"Range start: {start}")
            self._logger.debug(f"Range end: {end}")
            hour_request = ResultSetRequest(
                endpoint=request.endpoint,
                array_key=request.array_key,
                page_size=request.page_size,
                time_range=TimeRange(start, end),
                time_parameter_prefix=request.time_parameter_prefix,
            )
            yield self.get_result_set(hour_request)
            start = end

    def _get(
        self, endpoint: str, query_arguments: dict[str, Union[int, str]]
    ) -> dict[str, Any]:
        """Submits a GET request.

        Raises:
            requests.HTTPError: The Zoom API returned a non-OK response
                on every attempt. Returning such a response's body
                instead would hide the cause: the only caller goes on to
                index `next_page_token`, so a missing scope or an expired
                token reaches the engineer as `KeyError` naming a
                pagination field rather than as the 401 it is.
        """
        # The attempts are counted rather than counted down to, so that
        # the loop cannot spin: whether it exits is not left to
        # `raise_for_status`, which raises only for the status codes
        # `requests` classifies as errors.
        for attempt in range(self._MAX_RETRIES + 1):
            response = self._session.get(
                f"{_BASE_URL}{_VERSION}{endpoint}",
                params=query_arguments,
                timeout=_TIME_LIMIT,
            )
            if response.ok:
                return response.json()
            self._logger.warning("API response not ok")
            self._logger.warning(response.text)
            if attempt < self._MAX_RETRIES:
                self._logger.info("Waiting and then retrying")
                time.sleep(self._WAIT_TIME)
        self._logger.error("Max retries reached")
        error = requests.HTTPError(
            f"The Zoom API returned {response.status_code} for {endpoint}.",
            response=response,
        )
        # Raise this module's error, which names the endpoint, keeping
        # the one from `requests` as its cause when there is one.
        try:
            response.raise_for_status()
        except requests.HTTPError as from_requests:
            raise error from from_requests
        raise error


class ParallelClient:
    """A parallel Zoom API client.

    Method:
        get_specific_entity_info
    """

    # pylint: disable=too-few-public-methods

    _MAX_RETRIES: Final = 5
    _REGULAR_WAIT_TIME: Final = 1
    ###########################################################################
    #
    # Associated with the code `124` is the following message:
    #
    #   Invalid access token.
    #
    # The error message, however, is (often) wrong. The same access token is
    # successfully used later to collect data from the Zoom API.
    #
    #####
    #
    # Associated with the code `400` is the following message:
    #
    #   System error, please try again later.
    #
    #####
    #
    # Associated with the code `4001` is the following message:
    #
    #   You have reached the maximum per-second rate limit for this API.
    #   Try again later.
    #
    #####
    #
    # Associated with the code `160005` is the following message:
    #
    #   502
    #
    # Yes, the message is simply "502".
    _TRY_AGAIN_CODES: Final = (124, 400, 429, 4001, 160005)

    def __init__(
        self,
        resource: Resource,
        endpoint_template: string.Template,
        id_name: Optional[str] = None,
        batch_size: _constants.RateLimit = _constants.RateLimit.LIGHT,
    ) -> None:
        self._api_resource = resource
        self._endpoint_template = endpoint_template
        self._id_name = id_name
        self._batch_size = batch_size

    def get_specific_entity_info(self, ids: list[str]) -> list[dict[str, Any]]:
        """Fetches info about specific entities.

        Args:
            ids: IDs of specific entities.
        """
        responses = []
        entity_count = len(ids)
        self._api_resource.logger.debug(f"Entity count: {entity_count}")
        idx = 0
        retries = 0
        while idx < entity_count:
            id_batch = ids[idx : idx + self._batch_size]
            coroutine = self._collect_responses(id_batch)
            try:
                response_batch = asyncio.run(coroutine)
            except (
                aiohttp.ClientConnectionError,
                aiohttp.ClientConnectorError,
                aiohttp.ClientPayloadError,
                aiohttp.ConnectionTimeoutError,
                aiohttp.ContentTypeError,
                TryAgainError,
            ) as error:
                self._api_resource.logger.debug("Batch failed")
                self._api_resource.logger.debug(error)
                if retries > self._MAX_RETRIES:
                    raise error
                self._api_resource.logger.debug("Waiting before retrying")
                # The wait time is random in case two or more separate
                # processes are hitting the Zoom API. Were the wait time
                # fixed, the separate processes could become synchronized.
                # That is, both processes could wake up at the same time,
                # encounter the rate-limit error, and go to sleep at the
                # same time. Thus neither would progress.
                wait_time = random.randint(80, 120)
                time.sleep(wait_time)
                self._api_resource.logger.debug("Retrying")
                retries += 1
                continue
            retries = 0
            responses.extend(response_batch)
            idx += self._batch_size
            time.sleep(self._REGULAR_WAIT_TIME)
            self._api_resource.logger.debug(
                f"Number of responses collected: {len(responses)}"
            )
        assert len(responses) == entity_count
        return responses

    async def _collect_responses(self, ids: list[str]) -> list[dict[str, Any]]:
        tasks = []
        async with aiohttp.ClientSession(
            _BASE_URL, headers=self._api_resource.headers
        ) as session:
            for id_ in ids:
                coroutine = self._get_response(session, id_)
                tasks.append(coroutine)
            return await asyncio.gather(*tasks)

    async def _get_response(
        self,
        session: aiohttp.ClientSession,
        id_: str,
    ) -> dict[str, Any]:
        endpoint = self._endpoint_template.substitute(identifier=id_)
        async with session.get(
            f"{_VERSION}{endpoint}",
            params={_constants.PAGE_SIZE: _constants.MaxPageSize.MEDIUM},
        ) as response:
            if not response.ok:
                text = await response.text()
                self._api_resource.logger.debug(
                    f"Response for {id_} not ok\n"
                    f"Status: {response.status}\n"
                    f"Reason: {response.reason}\n"
                    f"Text: {text}"
                )
            if response.status >= 500:
                raise TryAgainError(f"Response status: {response.status}")
            if response.content_type in (
                "application/octet-stream",
                "text/vtt",
            ):
                text = await response.text()
                json_response = {TRANSCRIPT: text}
            else:
                json_response = await response.json()
        code = json_response.get(CODE)
        if code in self._TRY_AGAIN_CODES:
            raise TryAgainError(f"Response code: {code}")
        if self._id_name and self._id_name not in json_response:
            json_response[self._id_name] = id_
        return json_response


def _assemble_query_arguments(
    request: ResultSetRequest,
) -> dict[str, int | str]:
    """Assembles query arguments for a Zoom API request."""
    query_arguments: dict[str, int | str] = {
        _constants.PAGE_SIZE: request.page_size,
    }
    if request.time_range:
        query_arguments[f"{request.time_parameter_prefix}from"] = (
            request.time_range.start.strftime(_TIMESTAMP_FORMAT)
        )
        query_arguments[f"{request.time_parameter_prefix}to"] = (
            request.time_range.end.strftime(_TIMESTAMP_FORMAT)
        )
    if request.additional_query_arguments:
        query_arguments.update(request.additional_query_arguments)
    return query_arguments
