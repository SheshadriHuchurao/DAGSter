"""Snowflake helper for the RPAC warehouse pallet scanning-events pipeline.

Mirrors the haus pattern: a thin ``BaseClient`` subclass that reuses
``create_stage_from_env_vars``. The database is
NOT hardcoded — it comes from the resource's SNOWFLAKE_DATABASE, so objects are
qualified by SCHEMA only (``RPAC.<name>``) and resolve in the session database
(prod data_lake in production, your dev DB locally), exactly like haus.

Unlike a static-schema loader, this client reconciles the target table's
columns each run: it creates the table if absent and adds any genuinely new
column (to the right) before the COPY, so the vendor feed can drift without a
code change. The COPY itself matches columns BY NAME, so a file missing a
column simply loads NULL for it.
"""

import logging
import pathlib

from snowflake.connector.connection import SnowflakeConnection

from sharkninja.common import snowflake as sn_snowflake

from . import _constants

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for one RPAC operation-type table."""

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

    def create_schema(self) -> None:
        """Creates the RPAC schema in the session database if absent."""
        self._connection.execute_string(
            f"CREATE SCHEMA IF NOT EXISTS {_constants.SCHEMA_NAME};"
        )

    def create_table_if_absent(self, table: str, columns: list[str]) -> None:
        """Creates ``table`` with metadata columns first, then ``columns``.

        ``columns`` are normalized source column names, loaded in file order.
        All are VARCHAR (raw values preserved). No-op if the table exists.
        """
        cols_ddl = ",\n    ".join(f"{col} varchar" for col in columns)
        ddl = (
            f"CREATE TABLE IF NOT EXISTS {table} (\n"
            f"    {_constants.META_LOADED_AT} timestamp_tz not null "
            f"default current_timestamp(),\n"
            f"    {_constants.META_FILENAME} varchar,\n"
            f"    {cols_ddl}\n"
            f");"
        )
        self._connection.execute_string(ddl)

    def existing_columns(self, table: str) -> set[str]:
        """Returns the table's current column names (upper-cased)."""
        cursor = self._connection.cursor()
        try:
            cursor.execute(f"SELECT * FROM {table} WHERE 1 = 0")
            return {desc[0].upper() for desc in cursor.description}
        finally:
            cursor.close()

    def add_columns(self, table: str, columns: list[str]) -> None:
        """Adds each column (VARCHAR) to the right of ``table`` if absent."""
        for col in columns:
            self._connection.execute_string(
                f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col} varchar;"
            )

    def ensure_stage(self, s3_prefix: str, stage_name: str) -> None:
        """Creates/replaces the external stage over our S3 landing prefix.

        Reuses BaseClient's ``create_stage_from_env_vars`` (same as haus): the
        stage points at ``s3_prefix`` in our own ``DAGSTER_AWS_BUCKET``.
        Replacing the stage does not reset Snowflake's per-table COPY load
        history, so ``FORCE = FALSE`` de-duplication still works across runs.
        """
        self.create_stage_from_env_vars(s3_prefix, stage_name)

    def copy_files(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        table: str,
        stage_name: str,
        files: list[str],
        columns: list[str],
        loaded_at_iso: str,
    ) -> None:
        """Appends the given staged CSV ``files`` into ``table``.

        ``columns`` are the file's normalized column names in FILE ORDER; the
        COPY maps ``$1..$N`` positionally onto them (so a file that omits a
        table column simply doesn't set it -> NULL, and a differently-shaped
        file uses its own mapping). ``_FILENAME`` is taken from
        ``METADATA$FILENAME`` and ``_LOADED_AT`` from a fixed load timestamp.
        ``FORCE = FALSE`` skips files already in the load history.
        """
        positions = ", ".join(f"${i}" for i in range(1, len(columns) + 1))
        target_cols = ", ".join(columns)
        files_list = ", ".join(
            "'" + name.replace("'", "''") + "'" for name in files
        )
        sql = (
            f"COPY INTO {table} "
            f"({target_cols}, {_constants.META_FILENAME}, "
            f"{_constants.META_LOADED_AT})\n"
            f"FROM (\n"
            f"    SELECT {positions}, METADATA$FILENAME, "
            f"'{loaded_at_iso}'::timestamp_tz\n"
            f"    FROM @{stage_name}\n"
            f")\n"
            f"FILES = ({files_list})\n"
            f"FILE_FORMAT = (\n"
            f"    TYPE = 'CSV'\n"
            f"    SKIP_HEADER = 1\n"
            f"    FIELD_OPTIONALLY_ENCLOSED_BY = '\"'\n"
            # The vendor escapes embedded quotes backslash-style inside quoted
            # fields (e.g. 10.25\" Fry), not RFC-style (""), so tell Snowflake
            # the escape char is backslash. Confirmed the only backslashes in
            # the feed are these \" escapes.
            f"    ESCAPE = '\\\\'\n"
            f"    EMPTY_FIELD_AS_NULL = TRUE\n"
            f"    TRIM_SPACE = TRUE\n"
            f")\n"
            f"FORCE = FALSE\n"
            f"ON_ERROR = 'ABORT_STATEMENT';"
        )
        self._connection.execute_string(sql)
