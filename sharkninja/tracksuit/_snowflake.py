"""Snowflake helper for the Tracksuit pipeline.

A BaseClient subclass, because the common Client stages a fixed bucket.
"""

import pathlib
import uuid
from typing import Any

from sharkninja.common import snowflake as sn_snowflake

from . import _constants

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for the Tracksuit tables."""

    def create_table(self, endpoint: _constants.Endpoint) -> None:
        """Creates the schema and the table of an endpoint if absent."""
        self.execute_domain_script(
            "create_table",
            {
                "schema_name": _constants.SCHEMA_NAME,
                "table_name": endpoint.table_name,
            },
        )

    def copy_run(
        self, endpoint: _constants.Endpoint, folder: str, run_id: str
    ) -> int:
        """Appends one run's folder to the table. Then counts the run's rows.

        One COPY loads every file of the folder, or none of them.
        """
        run_id = str(uuid.UUID(run_id))
        self.execute_domain_script(
            "copy_into_table",
            {
                "table_name": endpoint.table_name,
                "stage_name": _constants.STAGE_NAME,
                "folder": folder,
            },
        )
        rows = self.execute_domain_script(
            "count_run",
            {"table_name": endpoint.table_name, "run_id": run_id},
        )
        return int(_first_row(rows)[0])

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA_NAME

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME


def _first_row(
    rows: list[dict[Any, Any] | tuple[Any, ...]],
) -> tuple[Any, ...]:
    """The first result row of a script, which must be a tuple."""
    if not rows or not isinstance(rows[0], tuple):
        raise RuntimeError(f"Expected a result row, got {rows!r}")
    return rows[0]
