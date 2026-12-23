"""This module is for interacting with the Data Kiosk API.

https://developer-docs.amazon.com/sp-api/docs/data-kiosk-api
"""

import logging
import string
import time
from typing import Final

import requests
import spapi

from sharkninja.amzn_sp import _account_info, _sp_api
from sharkninja.common import timestamp_utils

_QUERY_TEMPLATE: Final = string.Template(
    """
    query SalesByZipCode {
        analytics_vendorAnalytics_2024_09_30 {
            ${distributor_view}View(
                aggregateBy: DAY
                endDate: "${end_date}"
                startDate: "${start_date}"
                currencyCode: "${currency_code}"
            ) {
                startDate
                endDate
                metrics {
                    groupByKey {
                        asin
                        shipToZipCode
                    }
                    metrics {
                        shippedOrders {
                            shippedUnitsWithRevenue {
                                units
                                value {
                                amount
                                currencyCode
                                }
                            }
                        }
                        costs {
                            shippedCogs {
                                amount
                                currencyCode
                            }
                        }
                    }
                }
                marketplaceId
            }
        }
    }
"""
)


class Client:
    """A client of the Data Kiosk API.

    Methods:
        create_query
        get_document_id
    """

    _REQUEST_TIME_LIMIT: Final = 60  # 1 minute
    _RETRY_LIMIT: Final = 3

    def __init__(
        self, logger: logging.Logger, account: _account_info.Account
    ) -> None:
        self._logger = logger
        self._account = account
        sp_api_client = _sp_api.make_client(account)
        self._queries_api = spapi.QueriesApi(sp_api_client.api_client)

    def create_query(
        self,
        date_range: timestamp_utils.DateRange,
        distributor_view: _sp_api.DistributorView,
    ) -> str:
        """Creates a query and returns its ID."""
        a_query = _QUERY_TEMPLATE.substitute(
            distributor_view=distributor_view.value.lower(),
            start_date=date_range.start_str,
            end_date=date_range.end_str,
            currency_code=self._account.marketplace.currency_code,
        )
        self._logger.debug("Creating Data Kiosk query:\n%s", a_query)
        response = self._queries_api.create_query(body={"query": a_query})
        self._logger.debug("Query ID: %s", response.query_id)
        return response.query_id

    def get_document_id(self, query_id: str) -> str:
        """Gets the document ID for a completed query."""
        error_count = 0
        while True:
            try:
                response = self._queries_api.get_query(query_id)
            except spapi.ApiException as error:
                self._logger.warning(
                    f"Error retrieving query {query_id}: {error}"
                )
                if error_count >= self._RETRY_LIMIT:
                    raise RuntimeError(
                        "Failed to retrieve the query after several retries."
                    ) from error
                error_count += 1
                time.sleep(30)
                continue
            self._logger.debug(
                f"Processing status: {response.processing_status}"
            )
            if response.processing_status == _sp_api.ProcessingStatus.DONE:
                self._logger.debug(
                    f"Data Document ID: {response.data_document_id}"
                )
                return response.data_document_id
            if response.processing_status == _sp_api.ProcessingStatus.FATAL:
                self._logger.warning(
                    f"Error Document ID: {response.error_document_id}"
                )
                return response.error_document_id
            time.sleep(30)

    def get_document_contents(self, document_id: str) -> str:
        """Returns the contents of the document."""
        retries = 0
        while True:
            try:
                get_document_response = self._queries_api.get_document(
                    document_id
                )
                break
            except spapi.ApiException as error:
                if retries >= self._RETRY_LIMIT:
                    raise RuntimeError(
                        "Failed to retrieve the document after several retries."
                    ) from error
                self._logger.warning(
                    f"Error retrieving document {document_id}: {error}"
                )
                retries += 1
                time.sleep(30)
        if not get_document_response.document_url:
            raise ValueError("The document response is missing a URL.")
        while True:
            try:
                signed_url_response = requests.get(
                    get_document_response.document_url,
                    timeout=self._REQUEST_TIME_LIMIT,
                )
                break
            except requests.RequestException as error:
                if retries > self._RETRY_LIMIT:
                    raise RuntimeError(
                        "Failed to get the document after several retries."
                    ) from error
                self._logger.warning(
                    f"Timeout while trying to get the document: {error}. "
                )
                retries += 1
        decoded = signed_url_response.content.decode("utf-8")
        if "not yet available" in decoded:
            raise _sp_api.NotYetAvailableError(decoded)
        return decoded.strip()
