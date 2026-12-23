"""Reusable Snowflake helpers for LightSource integrations."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

import pandas as pd
from snowflake.connector.pandas_tools import write_pandas

from sharkninja.apac_supply_chain.light_source_constant import (
    CBOM_PARENT_PROCESS_STATE_TABLE,
)
from sharkninja.apac_supply_chain.resources.lightsource_util import (
    _as_datetime,
    _ensure_state_table,
    _get_state_timestamp,
    _upsert_state_timestamp,
)


@dataclass(frozen=True)
class _ReplaceRowsPlan:
    """Prepared SQL identifiers for key-based row replacement."""

    stage_table: str
    quoted_columns: str
    quoted_key_columns: str
    join_predicate: str


@dataclass(frozen=True)
class ReplaceRowsScope:
    """Values identifying rows to clear before a scoped replacement."""

    columns: list[str]
    values: list[str]


def _normalize_replace_scope(
    table_name: str,
    columns: list[str],
    key_columns: list[str],
    scope: ReplaceRowsScope | None,
) -> ReplaceRowsScope:
    """Validate replacement keys and normalize optional scope values."""
    missing_keys = [key for key in key_columns if key not in columns]
    if missing_keys:
        raise ValueError(
            f"Missing key columns for {table_name}: {', '.join(missing_keys)}"
        )
    scope_columns = scope.columns if scope else []
    scope_values = [
        str(value) for value in (scope.values if scope else []) if value
    ]
    missing_scope_columns = [
        column for column in scope_columns if column not in columns
    ]
    if missing_scope_columns:
        raise ValueError(
            f"Missing scope columns for {table_name}: "
            f"{', '.join(missing_scope_columns)}"
        )
    return ReplaceRowsScope(scope_columns, scope_values)


def _delete_rows_by_scope(
    cursor: Any,
    table_name: str,
    scope: ReplaceRowsScope,
) -> None:
    """Delete all rows matching the supplied replacement scope."""
    scope_placeholders = ", ".join("%s" for _ in scope.values)
    scope_predicate = " OR ".join(
        f'"{column.replace(chr(34), chr(34) + chr(34))}" '
        f"IN ({scope_placeholders})"
        for column in scope.columns
    )
    cursor.execute(
        f"DELETE FROM {table_name} WHERE ({scope_predicate})",
        scope.values * len(scope.columns),
    )


class LightSourceSnowflake:
    """Snowflake helper for LightSource integration flows."""

    def __init__(self, snowflake_conn: Any) -> None:
        """Initialize the instance with required dependencies."""
        self.snowflake_conn = snowflake_conn

    def write_to_snowflake(
        self, dataframe: pd.DataFrame, table_name: str
    ) -> tuple[bool, int, int, Any]:
        """Writes a DataFrame to Snowflake using the pandas helper."""
        database, schema, base_table = self._split_qualified_table_name(
            table_name
        )
        write_kwargs: dict[str, Any] = {}
        target_table = table_name

        if schema:
            self._use_database_schema(database, schema)
            target_table = base_table
            write_kwargs["schema"] = schema
            if database:
                write_kwargs["database"] = database

        return write_pandas(
            self.snowflake_conn,
            dataframe,
            target_table,
            **write_kwargs,
        )

    @staticmethod
    def _split_qualified_table_name(
        table_name: str,
    ) -> tuple[str | None, str | None, str]:
        """Split table name into database, schema, and base table when qualified."""
        parts = [part.strip() for part in str(table_name).split(".")]
        if len(parts) == 3 and all(parts):
            return parts[0], parts[1], parts[2]
        if len(parts) == 2 and all(parts):
            return None, parts[0], parts[1]
        return None, None, str(table_name).strip()

    @staticmethod
    def _quote_identifier(identifier: str) -> str:
        """Quote a Snowflake identifier safely for USE statements."""
        escaped = str(identifier).replace('"', '""')
        return f'"{escaped}"'

    def _use_database_schema(
        self,
        database: str | None,
        schema: str,
    ) -> None:
        """Set current Snowflake database and schema for pandas temp stage creation."""
        cursor = self.snowflake_conn.cursor()
        try:
            if database:
                cursor.execute(
                    f"USE DATABASE {self._quote_identifier(database)}"
                )
            cursor.execute(f"USE SCHEMA {self._quote_identifier(schema)}")
        finally:
            cursor.close()

    def create_or_replace_varchar_table(
        self,
        table_name: str,
        columns: list[str],
    ) -> None:
        """Create or replace a Snowflake table using VARCHAR columns."""
        quoted_columns = [
            f'"{column.replace(chr(34), chr(34) + chr(34))}" VARCHAR'
            for column in columns
        ]
        if "_loaded_at" not in {column.casefold() for column in columns}:
            quoted_columns.append(
                "_loaded_at TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP()"
            )
        create_statement = (
            f"CREATE OR REPLACE TABLE {table_name} "
            f"({', '.join(quoted_columns)});"
        )
        cursor = self.snowflake_conn.cursor()
        try:
            cursor.execute(create_statement)
        finally:
            cursor.close()

    def create_varchar_table_if_not_exists(
        self,
        table_name: str,
        columns: list[str],
    ) -> None:
        """Create a Snowflake table when absent using VARCHAR columns."""
        quoted_columns = [
            f'"{column.replace(chr(34), chr(34) + chr(34))}" VARCHAR'
            for column in columns
        ]
        if "_loaded_at" not in {column.casefold() for column in columns}:
            quoted_columns.append(
                "_loaded_at TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP()"
            )
        create_statement = (
            f"CREATE TABLE IF NOT EXISTS {table_name} "
            f"({', '.join(quoted_columns)});"
        )
        cursor = self.snowflake_conn.cursor()
        try:
            cursor.execute(create_statement)
        finally:
            cursor.close()

    @staticmethod
    def _qualified_table_name(
        database: str | None,
        schema: str | None,
        table: str,
    ) -> str:
        """Build a qualified table name from optional database and schema."""
        parts = [part for part in (database, schema, table) if part]
        return ".".join(parts)

    @staticmethod
    def _quote_column(column: str) -> str:
        """Quote a column identifier for generated DML."""
        return f'"{str(column).replace(chr(34), chr(34) + chr(34))}"'

    def _build_replace_rows_plan(
        self,
        table_name: str,
        columns: list[str],
        key_columns: list[str],
    ) -> _ReplaceRowsPlan:
        """Prepare table names and predicates for replace_rows_by_key."""
        database, schema, base_table = self._split_qualified_table_name(
            table_name
        )
        stage_table = self._qualified_table_name(
            database,
            schema,
            f"{base_table}_TMP_{uuid4().hex.upper()}",
        )
        return _ReplaceRowsPlan(
            stage_table=stage_table,
            quoted_columns=", ".join(
                self._quote_column(column) for column in columns
            ),
            quoted_key_columns=", ".join(
                self._quote_column(column) for column in key_columns
            ),
            join_predicate=" AND ".join(
                "EQUAL_NULL("
                f"t.{self._quote_column(column)}, "
                f"s.{self._quote_column(column)})"
                for column in key_columns
            ),
        )

    def overwrite_table(
        self,
        dataframe: pd.DataFrame,
        table_name: str,
    ) -> None:
        """Replace a Snowflake table and load the provided DataFrame."""
        columns = [str(column) for column in dataframe.columns]
        self.create_or_replace_varchar_table(table_name, columns)
        if dataframe.empty:
            return

        load_frame = dataframe.where(pd.notnull(dataframe), None)
        write_result = self.write_to_snowflake(load_frame, table_name)
        if not write_result[0]:
            raise RuntimeError(f"Failed to load Snowflake table {table_name}")

    def replace_rows_by_key(
        self,
        dataframe: pd.DataFrame,
        table_name: str,
        key_columns: list[str],
        *,
        scope: ReplaceRowsScope | None = None,
    ) -> None:
        """Replace rows matching keys and optionally clear affected scopes."""
        columns = [str(column) for column in dataframe.columns]
        self.create_varchar_table_if_not_exists(table_name, columns)
        normalized_scope = _normalize_replace_scope(
            table_name, columns, key_columns, scope
        )
        if dataframe.empty and not normalized_scope.values:
            return

        if dataframe.empty:
            cursor = self.snowflake_conn.cursor()
            try:
                cursor.execute("BEGIN")
                try:
                    _delete_rows_by_scope(cursor, table_name, normalized_scope)
                    cursor.execute("COMMIT")
                except Exception:
                    cursor.execute("ROLLBACK")
                    raise
            finally:
                cursor.close()
            return

        plan = self._build_replace_rows_plan(table_name, columns, key_columns)
        cursor = self.snowflake_conn.cursor()
        try:
            cursor.execute(
                f"CREATE TEMPORARY TABLE {plan.stage_table} LIKE {table_name}"
            )
            load_frame = dataframe.where(pd.notnull(dataframe), None)
            write_result = self.write_to_snowflake(
                load_frame,
                plan.stage_table,
            )
            if not write_result[0]:
                raise RuntimeError(
                    f"Failed to load Snowflake staging table {plan.stage_table}"
                )
            cursor.execute("BEGIN")
            try:
                if normalized_scope.columns and normalized_scope.values:
                    _delete_rows_by_scope(cursor, table_name, normalized_scope)
                cursor.execute(
                    f"DELETE FROM {table_name} t USING "
                    f"(SELECT DISTINCT {plan.quoted_key_columns} "
                    f"FROM {plan.stage_table}) s "
                    f"WHERE {plan.join_predicate}"
                )
                cursor.execute(
                    f"INSERT INTO {table_name} ({plan.quoted_columns}) "
                    f"SELECT {plan.quoted_columns} FROM {plan.stage_table}"
                )
                cursor.execute("COMMIT")
            except Exception:
                cursor.execute("ROLLBACK")
                raise
        finally:
            try:
                cursor.execute(f"DROP TABLE IF EXISTS {plan.stage_table}")
            finally:
                cursor.close()

    def merge_to_snowflake(
        self,
        dataframe: pd.DataFrame,
        table_name: str,
        key_columns: list[str],
    ) -> tuple[bool, int, int, Any]:
        """Writes a DataFrame to Snowflake using the same load path as write_to_snowflake."""
        del key_columns
        return self.write_to_snowflake(dataframe, table_name)

    def ensure_cbom_parent_process_state_table(self) -> None:
        """Ensure the CBOM parent-level process state table exists."""
        ddl = f"""
        CREATE TABLE IF NOT EXISTS {CBOM_PARENT_PROCESS_STATE_TABLE} (
            parent_part_id VARCHAR,
            parent_external_id VARCHAR,
            latest_revision_last_updated_ts TIMESTAMP_TZ,
            status VARCHAR,
            last_run_id VARCHAR,
            completed_ts_utc TIMESTAMP_TZ,
            updated_ts_utc TIMESTAMP_TZ,
            _loaded_at TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP()
        )
        """
        cursor = self.snowflake_conn.cursor()
        try:
            cursor.execute(ddl)
        finally:
            cursor.close()

    def get_completed_cbom_parent_states(self) -> dict[str, Any]:
        """Return completed CBOM parent IDs and their latest completed timestamp."""
        cursor = self.snowflake_conn.cursor()
        try:
            cursor.execute(
                f"""
                SELECT parent_part_id, latest_revision_last_updated_ts
                FROM {CBOM_PARENT_PROCESS_STATE_TABLE}
                WHERE status = 'COMPLETED'
                """
            )
            rows = cursor.fetchall()
        finally:
            cursor.close()
        return {
            str(parent_part_id): _as_datetime(last_updated_ts)
            for parent_part_id, last_updated_ts in rows
            if parent_part_id
        }

    def upsert_cbom_parent_states(
        self,
        parent_states: list[dict[str, Any]],
        run_id: str,
    ) -> None:
        """Mark CBOM parent roots completed for their current LightSource timestamp."""
        if not parent_states:
            return
        self.ensure_cbom_parent_process_state_table()
        cursor = self.snowflake_conn.cursor()
        try:
            for parent_state in parent_states:
                cursor.execute(
                    f"""
                    MERGE INTO {CBOM_PARENT_PROCESS_STATE_TABLE} t
                    USING (
                        SELECT
                            %s AS parent_part_id,
                            %s AS parent_external_id,
                            %s AS latest_revision_last_updated_ts,
                            'COMPLETED' AS status,
                            %s AS last_run_id,
                            CURRENT_TIMESTAMP() AS completed_ts_utc,
                            CURRENT_TIMESTAMP() AS updated_ts_utc
                    ) s
                    ON t.parent_part_id = s.parent_part_id
                    WHEN MATCHED THEN UPDATE SET
                        parent_external_id = s.parent_external_id,
                        latest_revision_last_updated_ts = s.latest_revision_last_updated_ts,
                        status = s.status,
                        last_run_id = s.last_run_id,
                        completed_ts_utc = s.completed_ts_utc,
                        updated_ts_utc = s.updated_ts_utc
                    WHEN NOT MATCHED THEN INSERT (
                        parent_part_id,
                        parent_external_id,
                        latest_revision_last_updated_ts,
                        status,
                        last_run_id,
                        completed_ts_utc,
                        updated_ts_utc
                    ) VALUES (
                        s.parent_part_id,
                        s.parent_external_id,
                        s.latest_revision_last_updated_ts,
                        s.status,
                        s.last_run_id,
                        s.completed_ts_utc,
                        s.updated_ts_utc
                    )
                    """,
                    (
                        parent_state["parent_part_id"],
                        parent_state.get("parent_external_id"),
                        parent_state.get("latest_revision_last_updated_ts"),
                        run_id,
                    ),
                )
        finally:
            cursor.close()

    def transform_payload_to_df(
        self, payload: list[dict[str, Any]]
    ) -> pd.DataFrame:
        """Transforms a list of payload rows into a DataFrame."""
        return pd.DataFrame(payload)

    def execute_sql(self, file_path: str | Path) -> pd.DataFrame:
        """Execute a SQL file and return the result as a DataFrame."""
        sql_path = Path(file_path)
        sql_text = sql_path.read_text(encoding="utf-8")
        cursor = self.snowflake_conn.cursor()
        try:
            cursor.execute(sql_text)
            rows = cursor.fetchall()
            columns = [
                description[0] for description in cursor.description or []
            ]
        finally:
            cursor.close()
        return pd.DataFrame(rows, columns=columns)

    def fetch_data(self, sql_file: str | Path) -> pd.DataFrame:
        """Fetch data from Snowflake using a SQL file."""
        return self.execute_sql(sql_file)

    def convert_to_dict(self, dataframe: pd.DataFrame) -> list[dict[str, Any]]:
        """Convert a DataFrame into row dictionaries with string column keys."""
        if dataframe.empty:
            return []
        return [
            {str(column).lower(): value for column, value in row.items()}
            for row in dataframe.to_dict(orient="records")
        ]

    def log_api_response(self, response: Any) -> Any:
        """Returns the raw response so the caller can log it consistently."""
        return response

    def ensure_state_table(self) -> None:
        """Ensures that the shared LightSource sync state table exists."""
        _ensure_state_table(self.snowflake_conn)

    def get_state_timestamp(self, entity_name: str) -> Any:
        """Returns the last successful sync timestamp for an entity."""
        return _get_state_timestamp(self.snowflake_conn, entity_name)

    def upsert_state_timestamp(
        self,
        entity_name: str,
        last_success_ts_utc: Any,
        run_id: str,
    ) -> None:
        """Persists the latest successful sync timestamp for an entity."""
        _upsert_state_timestamp(
            self.snowflake_conn,
            entity_name,
            last_success_ts_utc,
            run_id,
        )
