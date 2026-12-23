"""Snowflake helper for Claude Analytics."""

import logging
import pathlib

from snowflake.connector.connection import SnowflakeConnection

from sharkninja.common import snowflake as sn_snowflake

from . import _constants

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for Claude Analytics."""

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

    def create_table(self, table_name: str, column_name: str) -> None:
        """Creates a table if it does not exist."""
        mapping = {
            "schema_name": _constants.SCHEMA_NAME,
            "table_name": table_name,
            "column_name": column_name,
        }
        self.execute_domain_script("create_table", mapping)

    def delete_by_date(self, table_name: str, report_date: str) -> None:
        """Deletes existing rows for a specific report date."""
        mapping = {
            "table_name": table_name,
            "report_date": report_date,
        }
        self.execute_domain_script("delete_by_date", mapping)

    def truncate_table(self, table_name: str) -> None:
        """Truncates a table using the shared common SQL script."""
        self._execute_common_script(
            "truncate_table", {"data_set_name": table_name}
        )

    def copy_into_table(
        self,
        table_name: str,
        stage_name: str,
        column_name: str,
        report_date: str,
    ) -> None:
        """Copies data from a stage into the table for a specific date."""
        key_id, secret_key = self._get_aws_credentials()
        mapping = {
            "table_name": table_name,
            "stage_name": stage_name,
            "column_name": column_name,
            "key_id": key_id,
            "secret_key": secret_key,
            "report_date": report_date,
        }
        self.execute_domain_script("copy_into_table", mapping)
