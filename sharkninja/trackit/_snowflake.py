"""Snowflake helper for the TrackIT active-shipments pipeline."""

import pathlib

from sharkninja.common import snowflake as sn_snowflake

from . import _constants

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for TrackIT active shipments."""

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA_NAME

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME

    def create_tables(self) -> None:
        """Creates the schema, the typed shipments table, and its transient
        staging table, if they are not already present.
        """
        mapping = {
            "schema_name": _constants.SCHEMA_NAME,
            "table_name": _constants.SHIPMENTS_TABLE,
            "staging_table": _constants.SHIPMENTS_STAGING_TABLE,
        }
        self.execute_domain_script("create_table", mapping)

    def load_staging(self, file_path: str) -> None:
        """The transient staging table loaded from a single staged day's gzipped
        JSON file: the raw record lands in ``_RAW`` and every typed column is
        derived from it. The live table is not touched.
        """
        mapping = {
            "staging_table": _constants.SHIPMENTS_STAGING_TABLE,
            "stage_name": _constants.SHIPMENTS_STAGE,
            "file_path": file_path,
        }
        self.execute_domain_script("load_staging", mapping)

    def swap_into_table(self) -> None:
        """The live shipments table replaced with the staging rows in a single
        atomic ``INSERT OVERWRITE``.
        """
        mapping = {
            "table_name": _constants.SHIPMENTS_TABLE,
            "staging_table": _constants.SHIPMENTS_STAGING_TABLE,
        }
        self.execute_domain_script("swap_into_table", mapping)

    def count_staging_rows(self) -> int:
        """The number of rows currently in the staging table."""
        return self._count(_constants.SHIPMENTS_STAGING_TABLE)

    def count_rows(self) -> int:
        """The number of rows currently in the live shipments table."""
        return self._count(_constants.SHIPMENTS_TABLE)

    def _count(self, table_name: str) -> int:
        """The row count of ``table_name``."""
        results = self.execute_domain_script(
            "count_rows", {"table_name": table_name}
        )
        return int(results[0][0])
