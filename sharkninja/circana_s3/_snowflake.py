"""Snowflake helpers for the Circana S3 ingestion pipeline."""

import pathlib
from collections.abc import Sequence

from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

from . import _constants

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for the Circana landing tables and their load history.

    Every statement runs in the schema set by ``create_and_set_schema``, so no
    database is ever named in the SQL.
    """

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME

    def create_history_table(self) -> None:
        """Creates the load-history table, if it is not already present."""
        self.execute_domain_script(
            "create_history_table",
            {"history_table": _quote(_constants.HISTORY_TABLE)},
        )

    def get_loaded_etags(self, table_name: str) -> dict[str, str]:
        """The ETag last loaded for each S3 key, for one landing table."""
        rows = self.execute_domain_script(
            "select_loaded_etags",
            {
                "history_table": _quote(_constants.HISTORY_TABLE),
                "table_name_literal": utils.escape_sql_literal(table_name),
            },
        )
        return {str(row[0]): str(row[1]) for row in rows}

    def table_exists(self, table_name: str) -> bool:
        """Whether the table exists in the current schema."""
        rows = self.execute_domain_script(
            "count_tables",
            {"table_name_literal": utils.escape_sql_literal(table_name)},
        )
        return int(rows[0][0]) > 0

    def create_table_from_staging(
        self, table_name: str, staging_table: str
    ) -> None:
        """Creates an empty landing table shaped like the staging table, plus
        a ``_LOADED_AT TIMESTAMP_TZ NOT NULL`` column.
        """
        self.execute_domain_script(
            "create_table_from_staging",
            {
                "table_name": _quote(table_name),
                "staging_table": _quote(staging_table),
                "loaded_at_column": _quote(_constants.LOADED_AT_COLUMN),
            },
        )

    def get_column_names(self, table_name: str) -> list[str]:
        """The table's column names, in ordinal order."""
        rows = self.execute_domain_script(
            "select_column_names",
            {"table_name_literal": utils.escape_sql_literal(table_name)},
        )
        return [str(row[0]) for row in rows]

    def add_varchar_column(self, table_name: str, column_name: str) -> None:
        """Adds a nullable VARCHAR column to the table."""
        self.execute_domain_script(
            "add_varchar_column",
            {
                "table_name": _quote(table_name),
                "column_name": _quote(column_name),
            },
        )

    def load_file(
        self,
        table_name: str,
        staging_table: str,
        column_names: Sequence[str],
        file_info: dict[str, str],
    ) -> None:
        """Replaces one file's rows in the landing table and records its ETag,
        all in one transaction so a failed load leaves no partial file behind.
        """
        quoted_columns = ", ".join(_quote(c) for c in column_names)
        mapping = {
            "table_name": _quote(table_name),
            "staging_table": _quote(staging_table),
            "history_table": _quote(_constants.HISTORY_TABLE),
            "column_list": quoted_columns,
            "raw_filename_column": _quote(_constants.RAW_FILENAME_COLUMN),
            "loaded_at_column": _quote(_constants.LOADED_AT_COLUMN),
            "raw_filename": utils.escape_sql_literal(
                raw_filename(file_info["key"])
            ),
            "file_source": utils.escape_sql_literal(file_info["file_source"]),
            "s3_key": utils.escape_sql_literal(file_info["key"]),
            "etag": utils.escape_sql_literal(file_info["etag"]),
            "table_name_literal": utils.escape_sql_literal(table_name),
        }
        try:
            self.execute_domain_script("load_file", mapping)
        except Exception:
            # The script opens an explicit transaction; without a rollback the
            # session would keep it open and hold locks on the landing table.
            self._connection.rollback()
            raise


def raw_filename(key: str) -> str:
    """The full S3 URI of a Circana file, which identifies it across prefixes."""
    return f"s3://{_constants.BUCKET}/{key}"


def _quote(identifier: str) -> str:
    """A quoted Snowflake identifier."""
    return utils.quote_snowflake_identifier(identifier)
