"""Snowflake helper for Meltwater: a BaseClient subclass running the
domain's SQL scripts."""

import logging
import pathlib
from typing import Any

from snowflake.connector.connection import SnowflakeConnection

from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

from . import _constants

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for Meltwater saved searches and analytics."""

    def __init__(
        self, logger: logging.Logger, connection: SnowflakeConnection
    ) -> None:
        super().__init__(logger, connection)

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA_NAME

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME

    def create_tables(self) -> None:
        """Creates the schema, JSON file format, and the four tables if absent."""
        mapping = {
            "schema_name": _constants.SCHEMA_NAME,
            "file_format": _constants.JSON_FILE_FORMAT,
            "searches_table": _constants.SEARCHES_TABLE,
            "analytics_table": _constants.SEARCH_ANALYTICS_TABLE,
            "engagement_table": _constants.SEARCH_ENGAGEMENT_TABLE,
            "top_analytics_table": _constants.SEARCH_TOP_ANALYTICS_TABLE,
        }
        self.execute_domain_script("create_tables", mapping)
        self._logger.info(
            f"Ensured Meltwater schema {_constants.SCHEMA_NAME}, file format "
            f"{_constants.JSON_FILE_FORMAT} and tables "
            f"{_constants.SEARCHES_TABLE}, "
            f"{_constants.SEARCH_ANALYTICS_TABLE}, "
            f"{_constants.SEARCH_ENGAGEMENT_TABLE}, "
            f"{_constants.SEARCH_TOP_ANALYTICS_TABLE} exist"
        )

    def copy_searches_into_table(
        self, stage_name: str, file_path: str
    ) -> None:
        """Appends one run's staged saved-search snapshot into Snowflake."""
        mapping = {
            "searches_table": _constants.SEARCHES_TABLE,
            "stage_name": stage_name,
            "file_path": file_path,
            "file_format": _constants.JSON_FILE_FORMAT,
        }
        responses = self.execute_domain_script(
            "copy_searches_into_table", mapping
        )
        self._log_load(
            f"Appended staged file {file_path} into "
            f"{_constants.SEARCHES_TABLE}",
            responses,
        )

    def merge_analytics_into_table(
        self, stage_name: str, file_path: str
    ) -> None:
        """Upserts one partition's staged analytics records into Snowflake.

        Keyed on (search_id, country_scope, report_date).
        """
        mapping = {
            "analytics_table": _constants.SEARCH_ANALYTICS_TABLE,
            "load_buffer_table": _constants.SEARCH_ANALYTICS_LOAD_BUFFER_TABLE,
            "stage_name": stage_name,
            "file_path": file_path,
            "file_format": _constants.JSON_FILE_FORMAT,
        }
        responses = self.execute_domain_script(
            "merge_analytics_into_table", mapping
        )
        self._log_load(
            f"Merged staged file {file_path} into "
            f"{_constants.SEARCH_ANALYTICS_TABLE} via "
            f"{_constants.SEARCH_ANALYTICS_LOAD_BUFFER_TABLE}",
            responses,
        )

    def merge_engagement_into_table(
        self, stage_name: str, file_path: str
    ) -> None:
        """Upserts one partition's staged engagement records into Snowflake.

        Keyed on (search_id, country_scope, report_date), the same grain as
        the analytics table.
        """
        mapping = {
            "engagement_table": _constants.SEARCH_ENGAGEMENT_TABLE,
            "engagement_load_buffer_table": _constants.SEARCH_ENGAGEMENT_LOAD_BUFFER_TABLE,
            "stage_name": stage_name,
            "file_path": file_path,
            "file_format": _constants.JSON_FILE_FORMAT,
        }
        responses = self.execute_domain_script(
            "merge_engagement_into_table", mapping
        )
        self._log_load(
            f"Merged staged file {file_path} into "
            f"{_constants.SEARCH_ENGAGEMENT_TABLE} via "
            f"{_constants.SEARCH_ENGAGEMENT_LOAD_BUFFER_TABLE}",
            responses,
        )

    def merge_top_analytics_into_table(
        self, stage_name: str, file_path: str
    ) -> None:
        """Upserts one partition's staged top-N breakdowns into Snowflake.

        Keyed on (search_id, country_scope, report_date, analytic_type) - the
        seven breakdowns share a table, so the type is part of the key.
        """
        mapping = {
            "top_analytics_table": _constants.SEARCH_TOP_ANALYTICS_TABLE,
            "top_analytics_load_buffer_table": (
                _constants.SEARCH_TOP_ANALYTICS_LOAD_BUFFER_TABLE
            ),
            "stage_name": stage_name,
            "file_path": file_path,
            "file_format": _constants.JSON_FILE_FORMAT,
        }
        responses = self.execute_domain_script(
            "merge_top_analytics_into_table", mapping
        )
        self._log_load(
            f"Merged staged file {file_path} into "
            f"{_constants.SEARCH_TOP_ANALYTICS_TABLE} via "
            f"{_constants.SEARCH_TOP_ANALYTICS_LOAD_BUFFER_TABLE}",
            responses,
        )

    def _log_load(self, summary: str, responses: list[Any]) -> None:
        """Logs a load summary plus whatever row counts Snowflake reported.

        Response rows are redacted before logging: their shape is not under
        our control and the COPY statements carry stage credentials.
        """
        self._logger.info(summary)
        for response in responses:
            self._logger.debug(
                f"Snowflake response: "
                f"{utils.redact_aws_credentials(str(response))}"
            )
