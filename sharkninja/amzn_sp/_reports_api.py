"""This module contains a client of the reports API."""

import datetime
import enum
import gzip
import json
import logging
import time
from typing import Any, Final

import requests
import spapi
import urllib3

import dagster
from sharkninja.amzn_sp import _account_info, _sp_api
from sharkninja.common import timestamp_utils

REPORT_OPTIONS: Final = "reportOptions"
DISTRIBUTOR_VIEW: Final = "distributorView"


# See "Verify that Report Processing is Complete"
# <https://developer-docs.amazon.com/sp-api/docs/reports-api-v2021-06-30-verify-that-the-report-processing-is-complete>.
_PROCESSING_ENDED: Final = (
    _sp_api.ProcessingStatus.CANCELLED,
    _sp_api.ProcessingStatus.DONE,
    _sp_api.ProcessingStatus.FATAL,
)


class ReportType(enum.StrEnum):
    """A report type offered by the Reports API."""

    INVENTORY = "GET_VENDOR_INVENTORY_REPORT"
    INVENTORY_HOURLY = "GET_VENDOR_REAL_TIME_INVENTORY_REPORT"
    SALES = "GET_VENDOR_SALES_REPORT"
    SALES_HOURLY = "GET_VENDOR_REAL_TIME_SALES_REPORT"
    TRAFFIC = "GET_VENDOR_TRAFFIC_REPORT"
    TRAFFIC_HOURLY = "GET_VENDOR_REAL_TIME_TRAFFIC_REPORT"


class Client:
    """A client of the reports API.

    See "Reports API v2021-06-30 Use Case Guide"
    <https://developer-docs.amazon.com/sp-api/docs/reports-api-v2021-06-30-use-case-guide>.

    Methods:
        create_daily_report
        create_hourly_report
        get_report_document_id
        get_document_contents
    """

    _REQUEST_TIME_LIMIT: Final = 60  # 1 minute
    _RETRY_LIMIT: Final = 3

    def __init__(
        self, logger: logging.Logger, account: _account_info.Account
    ) -> None:
        self._logger = logger
        self._account = account
        sp_api_client = _sp_api.make_client(account)
        self._reports_api = spapi.ReportsApi(sp_api_client.api_client)

    def create_daily_report(
        self,
        date_range: timestamp_utils.DateRange,
        report_type: ReportType,
        distributor_view: _sp_api.DistributorView,
    ) -> str:
        """Creates a daily report and returns its ID."""
        return self._create_report(
            {
                REPORT_OPTIONS: {
                    DISTRIBUTOR_VIEW: distributor_view,
                    "sellingProgram": "RETAIL",
                    "reportPeriod": "DAY",
                },
                "reportType": report_type,
                "dataStartTime": date_range.start_str,
                "dataEndTime": date_range.end_str,
                "marketplaceIds": [self._account.marketplace.marketplace_id],
            }
        )

    def create_daily_traffic_report(
        self,
        date_range: timestamp_utils.DateRange,
    ) -> str:
        """Creates a daily traffic report and returns its ID."""
        return self._create_report(
            {
                REPORT_OPTIONS: {
                    "reportPeriod": "DAY",
                },
                "reportType": ReportType.TRAFFIC,
                "dataStartTime": date_range.start_str,
                "dataEndTime": date_range.end_str,
                "marketplaceIds": [self._account.marketplace.marketplace_id],
            }
        )

    def create_hourly_report(
        self,
        time_range: dagster.PartitionKeyRange,
        report_type: ReportType,
    ) -> str:
        """Creates an hourly report and returns its ID."""
        start_time = timestamp_utils.hourly_partition_key_to_zulu_timestamp(
            time_range.start
        )
        end_time = timestamp_utils.hourly_partition_key_to_datetime(
            time_range.end
        ) + datetime.timedelta(hours=1)
        return self._create_report(
            {
                "reportType": report_type,
                "dataStartTime": start_time,
                "dataEndTime": timestamp_utils.datetime_to_zulu_timestamp(
                    end_time
                ),
                "marketplaceIds": [self._account.marketplace.marketplace_id],
            }
        )

    def get_report_document_id(self, report_id: str) -> str:
        """Returns the report document ID for the given report ID."""
        error_count = 0
        while True:
            try:
                response = self._reports_api.get_report(report_id)
            except spapi.ApiException as error:
                self._logger.warning(
                    f"Error retrieving report {report_id}: {error}"
                )
                if error_count >= self._RETRY_LIMIT:
                    raise RuntimeError(
                        "Failed to retrieve the report after several retries."
                    ) from error
                error_count += 1
                time.sleep(30)
                continue
            self._logger.debug(
                f"Processing status: {response.processing_status}"
            )
            if response.processing_status in _PROCESSING_ENDED:
                break
            time.sleep(30)
        if response.processing_status != _sp_api.ProcessingStatus.DONE:
            self._logger.warning(
                f'The processing status is not "{_sp_api.ProcessingStatus.DONE}". '
                f'It is "{response.processing_status}".'
            )
        assert response.report_document_id
        return response.report_document_id

    def get_document_contents(self, report_document_id: str) -> dict[str, Any]:
        """Returns the contents of the report document.

        Raises:
            DocumentRetrievalError: If there was an error retrieving the
                report document.
        """
        retries = 0
        while True:
            try:
                document_response = self._reports_api.get_report_document(
                    report_document_id
                )
                break
            except spapi.ApiException as error:
                if retries >= self._RETRY_LIMIT:
                    raise RuntimeError(
                        "Failed to retrieve the report document after several retries."
                    ) from error
                self._logger.warning(
                    f"Error retrieving report document {report_document_id}: {error}"
                )
                retries += 1
                time.sleep(30)
        if not document_response.url:
            raise ValueError("The document response is missing a URL.")
        if document_response.compression_algorithm != "GZIP":
            raise ValueError(
                f"Unexpected compression algorithm: {document_response.compression_algorithm}. "
                "Expected 'GZIP'."
            )
        retries = 0
        while True:
            try:
                signed_url_response = requests.get(
                    document_response.url, timeout=self._REQUEST_TIME_LIMIT
                )
                break
            except (
                requests.exceptions.ConnectionError,
                requests.exceptions.ReadTimeout,
            ) as error:
                if retries >= self._RETRY_LIMIT:
                    raise RuntimeError(
                        "Failed to get the report document after several retries."
                    ) from error
                self._logger.warning(
                    f"Error while trying to get the report document: {error}. "
                )
                retries += 1
                time.sleep(30)
        try:
            decompressed = gzip.decompress(signed_url_response.content)
        except gzip.BadGzipFile as error:
            self._logger.error(
                f"Content type: {type(signed_url_response.content)}"
            )
            self._logger.error(
                f"Response status code: {signed_url_response.status_code}"
            )
            self._logger.error(f"Reason: {signed_url_response.reason}")
            raise _sp_api.DocumentRetrievalError(
                "Failed to decompress the report document."
            ) from error
        json_str = decompressed.decode("utf-8")
        try:
            loaded_json = json.loads(json_str)
        except json.JSONDecodeError as error:
            raise _sp_api.DocumentRetrievalError(
                "Failed to decode the report document as JSON."
            ) from error
        if "errorDetails" in loaded_json:
            if (
                "report data for the requested date range is not yet available"
                in json_str
            ):
                raise _sp_api.NotYetAvailableError(json_str)
            raise _sp_api.DocumentRetrievalError(
                f"The report document contains error details:\n{json_str}"
            )
        return loaded_json

    def _create_report(self, payload: dict[str, Any]) -> str:
        """Submits a create-report request and returns the report ID."""
        retries = 0
        while True:
            try:
                response = self._reports_api.create_report(payload)
                break
            except (
                spapi.ApiException,
                urllib3.exceptions.ProtocolError,
            ) as error:
                if retries >= self._RETRY_LIMIT:
                    raise RuntimeError(
                        "Failed to create the report after several retries."
                    ) from error
                self._logger.warning(f"Error creating report: {error}")
                retries += 1
                time.sleep(30)
                continue
        self._logger.debug(f"Report ID: {response.report_id}")
        if not response.report_id:
            raise RuntimeError(
                "Failed to create the report: Missing report ID in the response."
            )
        return response.report_id
