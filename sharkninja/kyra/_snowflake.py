"""Snowflake client for the Kyra social posts ingestion."""

import logging
import pathlib

import snowflake.connector

import dagster
from sharkninja.common import snowflake as common_snowflake


class KyraSnowflakeClient(common_snowflake.BaseClient):
    """Snowflake client for one Kyra feed's schema.

    ``Client`` loads one file. This client copies a list of files.
    """

    def __init__(
        self,
        logger: logging.Logger | dagster.DagsterLogManager,
        connection: snowflake.connector.connection.SnowflakeConnection,
        schema: str,
    ) -> None:
        super().__init__(logger, connection)
        self._schema = schema

    @property
    def _schema_name(self) -> str:
        return self._schema

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / "sql"
