"""Snowflake helpers for the HAP allocation pipeline."""

import contextlib
import pathlib

import pandas as pd
from snowflake.connector import errors as snowflake_errors

from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

from . import _constants

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for the HAP table and its load history.

    The SQL names no database: it runs in the schema the client sets.
    """

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME

    def create_tables(self) -> None:
        """Creates the HAP table and the load-history table, if absent."""
        self.execute_domain_script(
            "create_table", {"table_name": _quote(_constants.TABLE)}
        )
        self.execute_domain_script(
            "create_history_table",
            {"history_table": _quote(_constants.HISTORY_TABLE)},
        )

    def get_loaded_etags(self) -> dict[str, str]:
        """The ETag last loaded for each S3 key."""
        rows = self.execute_domain_script(
            "select_loaded_etags",
            {"history_table": _quote(_constants.HISTORY_TABLE)},
        )
        return {str(row[0]): str(row[1]) for row in rows}

    def stage(self, extract_df: pd.DataFrame, database: str) -> int:
        """Row count after writing the extract to the temporary staging
        table that ``load_file`` reads.
        """
        return sn_snowflake.write_pandas_to_temp_table(
            self._connection,
            extract_df,
            database,
            _constants.SCHEMA,
            _constants.TABLE,
        )

    def load_file(self, s3_key: str, etag: str) -> None:
        """Appends the staged extract and records the file, in one
        transaction.
        """
        try:
            self.execute_domain_script(
                "load_file",
                {
                    "table_name": _quote(_constants.TABLE),
                    "staging_table": _quote(_constants.STAGING_TABLE),
                },
            )
            self.record_file(s3_key, etag)
            self._connection.commit()
        except Exception:
            # An open transaction holds locks on the table. A lost connection
            # cannot roll back. That error must not hide the first one.
            with contextlib.suppress(snowflake_errors.Error):
                self._connection.rollback()
            raise

    def record_file(self, s3_key: str, etag: str) -> None:
        """Records an extract as loaded, inside any open transaction."""
        self.execute_domain_script(
            "record_file", _history_mapping(s3_key, etag)
        )


def _history_mapping(s3_key: str, etag: str) -> dict[str, str]:
    """The load-history placeholders for one file.

    Keys match the name pattern and ETags are hex, so neither has a backslash.
    """
    return {
        "history_table": _quote(_constants.HISTORY_TABLE),
        "s3_key": utils.escape_sql_literal(s3_key),
        "etag": utils.escape_sql_literal(etag),
    }


def _quote(identifier: str) -> str:
    """A quoted Snowflake identifier."""
    return utils.quote_snowflake_identifier(identifier)
