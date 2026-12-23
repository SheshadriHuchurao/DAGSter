"""Snowflake helper for TEEXMA."""

import contextlib
import logging
import pathlib
from collections.abc import Mapping
from typing import Any

from snowflake.connector import connection as snowflake_connection
from snowflake.connector import errors as snowflake_errors

import dagster
from sharkninja.common import snowflake as sn_snowflake

from . import _constants

_SQL_DIR_NAME = "sql"
_ROWS_LOADED_COLUMN = "rows_loaded"
# COPY INTO returns FILE, STATUS, ROWS_PARSED, ROWS_LOADED, then error columns.
_ROWS_LOADED_INDEX = 3
_COPY_RESULT_MIN_COLUMNS = 4


class LoadError(RuntimeError):
    """A load whose row counts do not match the extracted snapshot."""


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for TEEXMA."""

    def __init__(
        self,
        logger: logging.Logger | dagster.DagsterLogManager,
        connection: snowflake_connection.SnowflakeConnection,
    ) -> None:
        super().__init__(logger, connection)

    def create_table(self, table_name: str) -> None:
        """Creates a table if it does not exist."""
        self.execute_domain_script(
            "create_table",
            {
                "table_name": table_name,
                "column_name": _constants.RECORD_COLUMN,
            },
        )

    def truncate_table(self, table_name: str) -> None:
        """Removes all rows of a table, inside any open transaction."""
        self._execute_common_script(
            "truncate_table", {"data_set_name": table_name}
        )

    def load_snapshot(
        self, run_folder: str, expected_counts: Mapping[str, int]
    ) -> dict[str, int]:
        """Replaces every table with one run's files in one transaction.

        The transaction commits only if every table loads its expected count.
        """
        loaded: dict[str, int] = {}
        try:
            self.execute_domain_script("begin_transaction")
            for data_set in _constants.DATA_SETS:
                table = _constants.table_name(data_set)
                self.truncate_table(table)
                responses = self.execute_domain_script(
                    "copy_into_table",
                    {
                        "table_name": table,
                        "stage_name": _constants.stage_name(data_set),
                        "column_name": _constants.RECORD_COLUMN,
                        "run_folder": run_folder,
                    },
                )
                loaded[data_set] = rows_loaded(responses)
            mismatched = {
                data_set: (loaded[data_set], expected_counts.get(data_set))
                for data_set in _constants.DATA_SETS
                if loaded[data_set] != expected_counts.get(data_set)
            }
            if mismatched:
                raise LoadError(
                    f"Loaded vs expected rows differ: {mismatched}"
                )
            self._connection.commit()
        except Exception:
            # An open transaction holds locks on the tables. A lost connection
            # cannot roll back. That error must not hide the first one.
            with contextlib.suppress(snowflake_errors.Error):
                self._connection.rollback()
            raise
        return loaded

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA_NAME

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME


def rows_loaded(responses: list[Any]) -> int:
    """The number of rows that COPY INTO loaded, summed over all files."""
    total = 0
    for response in responses:
        if isinstance(response, dict):
            value = response.get(_ROWS_LOADED_COLUMN) or response.get(
                _ROWS_LOADED_COLUMN.upper()
            )
        elif (
            isinstance(response, tuple)
            and len(response) >= _COPY_RESULT_MIN_COLUMNS
        ):
            value = response[_ROWS_LOADED_INDEX]
        else:
            continue
        if isinstance(value, int):
            total += value
    return total
