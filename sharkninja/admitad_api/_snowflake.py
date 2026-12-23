"""Snowflake helper for Admitad API."""

import logging
import pathlib

from snowflake.connector.connection import SnowflakeConnection

from sharkninja.common import snowflake as sn_snowflake

from . import _constants

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for Admitad API."""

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
        """Creates the actions report table."""
        schema_name = table_name.split(".", maxsplit=1)[0]
        mapping = {
            "schema_name": schema_name,
            "table_name": table_name,
            "column_name": column_name,
        }
        self.execute_domain_script("create_table", mapping)

    def copy_into_table(
        self, table_name: str, stage_name: str, column_name: str
    ) -> None:
        """Copies data from a stage into a table."""
        key_id, secret_key = self._get_aws_credentials()
        mapping = {
            "table_name": table_name,
            "stage_name": stage_name,
            "column_name": column_name,
            "key_id": key_id,
            "secret_key": secret_key,
        }
        self.execute_domain_script("copy_into_table", mapping)
