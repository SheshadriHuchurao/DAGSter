"""Snowflake helper for Haus.

A thin BaseClient subclass that runs the domain's own SQL scripts.
See ``haus.md`` for the script list.
"""

import logging
import pathlib

from snowflake.connector.connection import SnowflakeConnection

from sharkninja.common import snowflake as sn_snowflake

from . import _constants

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for Haus experiments, plan scenarios and past performance."""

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

    def create_table(self) -> None:
        """Creates the schema, JSON file format, and experiments table if absent."""
        mapping = {
            "schema_name": _constants.SCHEMA_NAME,
            "table_name": _constants.EXPERIMENTS_TABLE,
            "file_format": _constants.JSON_FILE_FORMAT,
            "id_column": _constants.ID_COLUMN,
            "data_column": _constants.DATA_COLUMN,
        }
        self.execute_domain_script("create_table", mapping)

    def copy_into_table(self, stage_name: str, file_path: str) -> None:
        """APPENDs one run's staged JSON file into the experiments table.

        ``file_path`` is the object path relative to the stage
        (``<run-ts>/experiments.json``); the COPY targets only that file so the
        other historical snapshots under the prefix are left untouched. Each
        staged array element (one experiment object, with its detail nested
        under ``experiment_results``) becomes one new row: the ``experiment_id``
        pulled into its own column, the object (minus ``_retrieved_at``) in the
        ``json_data`` VARIANT column, ``_retrieved_at`` (API call time, from the
        file) in its own column, and ``_loaded_at`` set to the COPY time. The
        load
        APPENDS (no MERGE/TRUNCATE) so each snapshot is retained and results can
        be tracked over time. To rebuild the table from S3, COPY the whole
        prefix with FORCE = TRUE instead.
        """
        mapping = {
            "table_name": _constants.EXPERIMENTS_TABLE,
            "stage_name": stage_name,
            "file_path": file_path,
            "file_format": _constants.JSON_FILE_FORMAT,
            "id_column": _constants.ID_COLUMN,
            "data_column": _constants.DATA_COLUMN,
        }
        self.execute_domain_script("copy_into_table", mapping)

    def create_plan_scenarios_table(self) -> None:
        """Creates the schema, JSON file format, and plan scenarios table if absent."""
        mapping = {
            "schema_name": _constants.SCHEMA_NAME,
            "table_name": _constants.PLAN_SCENARIOS_TABLE,
            "file_format": _constants.JSON_FILE_FORMAT,
        }
        self.execute_domain_script("create_plan_scenarios_table", mapping)

    def copy_into_plan_scenarios_table(
        self, stage_name: str, file_path: str
    ) -> None:
        """APPENDs one run's staged JSON file into the plan scenarios table.

        ``file_path`` is relative to the stage. The COPY loads only that file.
        """
        mapping = {
            "table_name": _constants.PLAN_SCENARIOS_TABLE,
            "stage_name": stage_name,
            "file_path": file_path,
            "file_format": _constants.JSON_FILE_FORMAT,
        }
        self.execute_domain_script("copy_into_plan_scenarios_table", mapping)

    def create_past_performance_table(self) -> None:
        """Creates the schema, JSON file format, and past performance table if absent."""
        mapping = {
            "schema_name": _constants.SCHEMA_NAME,
            "table_name": _constants.PAST_PERFORMANCE_TABLE,
            "file_format": _constants.JSON_FILE_FORMAT,
        }
        self.execute_domain_script("create_past_performance_table", mapping)

    def copy_into_past_performance_table(
        self, stage_name: str, file_path: str
    ) -> None:
        """APPENDs one run's staged JSON file into the past performance table.

        ``file_path`` is relative to the stage. The COPY loads only that file.
        """
        mapping = {
            "table_name": _constants.PAST_PERFORMANCE_TABLE,
            "stage_name": stage_name,
            "file_path": file_path,
            "file_format": _constants.JSON_FILE_FORMAT,
        }
        self.execute_domain_script("copy_into_past_performance_table", mapping)
