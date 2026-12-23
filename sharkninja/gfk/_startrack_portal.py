"""This module is for fetching data from the GfK StarTrack Portal."""

from email import message
from typing import Any, Final

import pydantic
import requests

import dagster

_TIME_LIMIT: Final = 300


class Resource(dagster.ConfigurableResource):
    """A StarTrack Portal resource."""

    api_key: str
    _logger: dagster.DagsterLogManager = pydantic.PrivateAttr()
    _session: requests.Session = pydantic.PrivateAttr()

    def setup_for_execution(
        self, context: dagster.InitResourceContext
    ) -> None:
        """Creates headers."""
        assert context.log
        self._logger = context.log
        self._session = requests.Session()
        headers = {
            "x-api-key": self.api_key,
            "Accept-Language": "en",
            "accept": "text/plain",
        }
        self._session.headers.update(headers)

    def get(self, url_end: str, **kwargs: Any) -> requests.Response:
        """Fetches data from the StarTrack Portal."""
        url = f"https://startrack.mi.gfk.com/api/v1/Reports{url_end}"
        self._logger.debug(f"Fetching {url}")
        try:
            response = self._session.get(
                url,
                timeout=_TIME_LIMIT,
                **kwargs,
            )
        except requests.exceptions.RequestException as error:
            self._logger.error(
                f"Request to StarTrack Portal failed for URL {url}: {error}"
            )
            raise
        self._logger.debug(f"Response status code: {response.status_code}")
        return response

    def get_monthly_report_exists(
        self, monthly_report_id: str, monthly_report_name: str, **kwargs: Any
    ) -> str:
        """Fetches data from the StarTrack Portal."""

        url = (
            f"https://startrack.mi.gfk.com/api/v1/Reports/{monthly_report_id}"
        )
        self._logger.info(
            f"Fetching report {monthly_report_name} using URL {url}"
        )
        try:
            response_report = self._session.get(
                url,
                timeout=_TIME_LIMIT,
                **kwargs,
                verify=False,
            )
        except requests.exceptions.RequestException as error:
            self._logger.error(
                f"Failed to fetch monthly report "
                f"{monthly_report_name} ({monthly_report_id}): {error}"
            )
            raise

        self._logger.debug(
            f"Response status code for report {monthly_report_name}: "
            f"{response_report.status_code}"
        )
        if response_report.status_code != 200:
            self._logger.error(f"Report {monthly_report_name} not found.")
            return "Failed"

        self._logger.info(
            f"Fetching report {monthly_report_name} completed successfully."
        )
        return "Success"

    def get_monthly_report_data(
        self, monthly_report_id: str, monthly_report_name: str, **kwargs: Any
    ) -> requests.Response:
        """Fetches data from the StarTrack Portal."""
        url = f"https://startrack.mi.gfk.com/api/v1/Reports/{monthly_report_id}/file?stream=true"
        self._logger.info(
            f"Extracting data for report {monthly_report_name} using URL {url}"
        )
        try:
            response_report_data = self._session.get(
                url, timeout=_TIME_LIMIT, **kwargs, verify=False
            )
        except requests.exceptions.RequestException as error:
            self._logger.error(
                f"Failed to extract data for monthly report "
                f"{monthly_report_name} ({monthly_report_id}): {error}"
            )
            raise
        self._logger.info(
            f"Extracted data for report {monthly_report_name} successfully."
        )
        return response_report_data


def extract_file_name(api_response: requests.Response) -> str | None:
    """Returns the file name from the Content-Disposition header, or None."""
    content_disposition = api_response.headers.get("Content-Disposition")
    if not content_disposition:
        return None
    # The email parser decodes RFC 2231 `filename*` values and removes quotes.
    header = message.Message()
    header["Content-Disposition"] = content_disposition
    return header.get_filename()
