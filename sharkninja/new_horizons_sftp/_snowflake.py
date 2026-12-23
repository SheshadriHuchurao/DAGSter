"""Snowflake helper for the New Horizons SFTP pipeline.

Follows the haus pattern: a thin :class:`~sharkninja.common.snowflake.BaseClient`
subclass that runs the domain's SQL scripts. The New Horizon tables are
schema-on-read (wide ``VARCHAR`` columns keyed off each CSV header), so the
create/alter step is built in Python; ``truncate`` and ``COPY`` are static
domain SQL scripts. ``BaseClient.create_stage_from_env_vars`` (which reads
``DAGSTER_AWS_BUCKET`` / ``DAGSTER_AWS_ACCESS_KEY_ID`` /
``DAGSTER_AWS_SECRET_ACCESS_KEY``) creates the stage over the run's S3 prefix.
"""

import logging
import pathlib

from snowflake.connector.connection import SnowflakeConnection

import dagster
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

from . import _constants

_SQL_DIR_NAME = "sql"
_VARCHAR = "VARCHAR(16777216)"


class Client(sn_snowflake.BaseClient):
    """Loads a New Horizons CSV from S3 into its typed Snowflake table."""

    def __init__(
        self,
        logger: logging.Logger | dagster.DagsterLogManager,
        connection: SnowflakeConnection,
    ) -> None:
        super().__init__(logger, connection)

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME

    def set_up(self) -> None:
        """Creates the target schema and the CSV file format if absent."""
        self.create_and_set_schema()
        self.execute_domain_script(
            "create_file_format", {"file_format": _constants.FILE_FORMAT}
        )

    def ensure_table(
        self, spec: _constants.SourceSpec, data_columns: list[str]
    ) -> None:
        """Creates the table if absent and adds any missing data columns.

        Data columns are wide ``VARCHAR`` (schema-on-read); the metadata
        columns are typed, including the repo-standard ``_loaded_at``
        ``TIMESTAMP_TZ NOT NULL`` load-audit column (stamped every run in
        ``_ingest``). Idempotent via ``IF NOT EXISTS``; identifiers are
        quoted so header names with spaces/reserved words are safe.
        """
        table = spec.qualified_table()
        quoted = [
            utils.quote_snowflake_identifier(column) for column in data_columns
        ]
        columns_def = ",\n    ".join(f"{q} {_VARCHAR}" for q in quoted)
        create_sql = (
            f"CREATE TABLE IF NOT EXISTS {table} (\n"
            f"    {columns_def},\n"
            f"    {_constants.INGEST_TIMESTAMP_COLUMN} TIMESTAMP_NTZ,\n"
            f"    {_constants.INGEST_JOB_COLUMN} {_VARCHAR},\n"
            f"    {_constants.LOADED_AT_COLUMN} TIMESTAMP_TZ NOT NULL\n"
            ")"
        )
        cursor = self._connection.cursor()
        try:
            cursor.execute(create_sql)
            for quoted_column in quoted:
                cursor.execute(
                    f"ALTER TABLE {table} "
                    f"ADD COLUMN IF NOT EXISTS {quoted_column} {_VARCHAR}"
                )
        finally:
            cursor.close()

    def load(
        self, spec: _constants.SourceSpec, stage_relative_path: str
    ) -> None:
        """Truncates the target table and COPYs the staged CSV into it."""
        table = spec.qualified_table()
        self.execute_domain_script("truncate_table", {"table_name": table})
        self.execute_domain_script(
            "copy_into_table",
            {
                "table_name": table,
                "stage_name": _constants.STAGE,
                "file_path": stage_relative_path,
                "file_format": _constants.FILE_FORMAT,
            },
        )

    def merge_weeks_of_supply(
        self,
        spec: _constants.SourceSpec,
        stage_relative_path: str,
    ) -> None:
        """Replaces today's snapshot via delete-insert (ET date boundary).

        1. COPY staged CSV into a temporary batch table.
        2. DELETE existing rows for today's Eastern date from the target.
        3. INSERT DISTINCT rows from the batch into the target.

        Same-day reruns replace the snapshot in place (idempotent).
        Different-day runs leave prior snapshots untouched (history grows).
        Full-row DISTINCT handles any source duplicates without requiring
        a uniqueness contract on specific columns.
        """
        table = spec.qualified_table()
        batch_table = f"{table}_BATCH"
        today_et = (
            "DATE(CONVERT_TIMEZONE('UTC', 'America/New_York',"
            " CURRENT_TIMESTAMP()))"
        )

        self.execute_domain_script(
            "merge_weeks_of_supply",
            {
                "table_name": table,
                "batch_table": batch_table,
                "stage_name": _constants.STAGE,
                "file_path": stage_relative_path,
                "file_format": _constants.FILE_FORMAT,
                "today_et": today_et,
            },
        )
