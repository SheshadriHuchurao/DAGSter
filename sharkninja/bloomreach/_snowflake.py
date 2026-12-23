"""Snowflake helper for the Bloomreach project."""

# pylint: disable=arguments-differ

import logging
import pathlib

from dagster_aws import s3
from snowflake.connector.connection import SnowflakeConnection

from sharkninja.common import snowflake as sn_snowflake

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake client helpers for Bloomreach."""

    def __init__(
        self, logger: logging.Logger, connection: SnowflakeConnection
    ) -> None:
        super().__init__(logger, connection)

    @property
    def _schema_name(self) -> str:
        # Schema name is provided by environment when assets run
        return "BLOOMREACH"

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        """Return the path to the Bloomreach SQL directory."""
        this_file = pathlib.Path(__file__)
        return this_file.parent / _SQL_DIR_NAME

    def create_table(self, table_name: str) -> None:
        """Create a table from a SQL script."""
        self.execute_domain_script(f"create_table_{table_name}")

    def create_stage_custom(
        self,
        s3_resource: s3.S3Resource,
        stage_name: str,
        bucket: str,
        path: str,
    ) -> None:
        """Create a Snowflake stage."""
        mapping = {
            "bucket": bucket,
            "key_id": str(s3_resource.aws_access_key_id),
            "secret_key": str(s3_resource.aws_secret_access_key),
            "dir_": path,
            "stage_name": stage_name,
        }
        self._execute_common_script("create_stage", mapping)

    def copy_into_table(self, table_name: str, stage_name: str) -> None:
        """Copy data from a stage into a table."""
        mapping = {"table_name": table_name, "stage_name": stage_name}
        self.execute_domain_script("copy_into_table", mapping)
