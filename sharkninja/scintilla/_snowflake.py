"""Snowflake client that runs the Walmart Cloud Feeds SQL scripts."""

import logging
import pathlib
import re
from typing import Any, NamedTuple, Optional

from snowflake.connector import connection as snowflake_connection
from snowflake.connector import errors as snowflake_errors

import dagster
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

from . import _constants, _schema

_SQL_DIR_NAME = "sql"
# COPY INTO returns one row per file: file, status, rows_parsed, rows_loaded...
_COPY_ROWS_LOADED_INDEX = 3
# The run path goes into the stage path in SQL, so it must be a plain id.
_RUN_PATH_PATTERN = re.compile(r"[A-Za-z0-9_-]+")
# Snowflake reads a backslash in a string literal as an escape, so only
# plain partition values go into the DELETE.
_VALUE_PATTERN = re.compile(r"[A-Za-z0-9_.: -]{1,64}")


class StagedLoad(NamedTuple):
    """One run's staged files of a table.

    With replace_from, the DELETE takes every value from the oldest staged.
    """

    run_path: str
    table_version: int
    columns: tuple[_schema.Column, ...] = ()
    replace_values: tuple[str, ...] = ()
    file_count: int = 0
    replace_from: bool = False


class SchemaChanges(NamedTuple):
    """Columns this run added, and columns that Walmart no longer sends."""

    added: tuple[str, ...] = ()
    vanished: tuple[str, ...] = ()


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for one feed.

    Each table has one row in the feed's versions table. Its version advances
    even when no rows change.
    """

    def __init__(
        self,
        logger: logging.Logger | dagster.DagsterLogManager,
        connection: snowflake_connection.SnowflakeConnection,
        feed: _constants.Feed = _constants.US_FEED,
    ) -> None:
        super().__init__(logger, connection)
        self._feed = feed

    def create_table(
        self,
        shared_table: _constants.SharedTable,
        columns: tuple[_schema.Column, ...],
    ) -> SchemaChanges:
        """The column changes, after the table has every Walmart column.

        A column that Walmart drops stays, with its data.
        """
        _schema.check_names(shared_table.table, columns)
        self._check_feed(shared_table)
        table_name = shared_table.snowflake_qualified_table
        definitions = [column.definition for column in columns]
        if shared_table.keep_raw:
            definitions.append(_schema.RAW_DEFINITION)
        self.create_and_set_schema()
        self.execute_domain_script(
            "create_table",
            {
                "table_name": table_name,
                "column_definitions": ",\n    ".join(definitions),
            },
        )
        existing = self.table_column_types(shared_table)
        self._match_types(shared_table, columns, existing)
        missing = _schema.missing_from(columns, set(existing))
        for column in missing:
            self.execute_domain_script(
                "add_column",
                {
                    "table_name": table_name,
                    "column_definition": column.definition,
                },
            )
        added = tuple(column.name for column in missing)
        if added:
            self._logger.warning(
                f"Added column(s) {', '.join(added)} to {table_name}."
            )
        return SchemaChanges(
            added, tuple(_schema.vanished_from(columns, set(existing)))
        )

    def table_columns(self, shared_table: _constants.SharedTable) -> set[str]:
        """The upper-case column names of the table, empty if it is absent."""
        return set(self.table_column_types(shared_table))

    def table_column_types(
        self, shared_table: _constants.SharedTable
    ) -> dict[str, _schema.ColumnType]:
        """Each column's type, precision and scale, by upper-case name."""
        responses = self.execute_domain_script(
            "select_table_columns",
            {
                "schema_name": self._check_feed(shared_table).schema_name,
                "table": shared_table.snowflake_table,
            },
        )
        return {
            str(row[0]).upper(): (str(row[1]), row[2], row[3])
            for row in responses
            if isinstance(row, tuple) and len(row) >= 4
        }

    def last_loaded_version(
        self, shared_table: _constants.SharedTable
    ) -> Optional[int]:
        """The last loaded table version, or None when the table is empty."""
        self._check_feed(shared_table)
        responses = self._run_on_versions(
            "select_last_loaded_version",
            {
                "table_name": shared_table.snowflake_qualified_table,
                "table": shared_table.snowflake_table,
            },
        )
        last = responses[-1] if responses else None
        value = last[0] if isinstance(last, tuple) and last else None
        return None if value is None else int(value)

    def record_loaded_version(
        self, shared_table: _constants.SharedTable, table_version: int
    ) -> None:
        """Records the version of a successful load, with or without rows.

        Without it, the change history could expire before the next change.
        """
        self._check_feed(shared_table)
        self._run_on_versions(
            "record_loaded_version",
            {
                "table": shared_table.snowflake_table,
                "table_version": str(table_version),
            },
        )

    def replace(
        self, shared_table: _constants.SharedTable, load: StagedLoad
    ) -> Optional[int]:
        """Rows loaded, or None, after the staged rows replace the old ones.

        It commits only if the COPY loaded every staged file and no newer
        version exists.
        """
        self._check_feed(shared_table)
        if not load.columns:
            raise ValueError(
                f"{shared_table.snowflake_qualified_table}: no columns to load."
            )
        if not _RUN_PATH_PATTERN.fullmatch(load.run_path):
            raise ValueError(f"Run path {load.run_path!r} is not a plain id.")
        condition, scope = "TRUE", "all rows"
        if shared_table.replace_by is not None:
            if not load.replace_values:
                raise ValueError(
                    f"{shared_table.snowflake_qualified_table}: no "
                    f"{shared_table.replace_by} values to replace."
                )
            unsafe = [
                value
                for value in load.replace_values
                if not _VALUE_PATTERN.fullmatch(value)
            ]
            if unsafe:
                raise ValueError(
                    f"{shared_table.snowflake_qualified_table}: "
                    f"{len(unsafe)} {shared_table.replace_by} value(s) have "
                    f"characters that the DELETE does not accept."
                )
            column = utils.quote_snowflake_identifier(
                shared_table.replace_by.upper()
            )
            values = ", ".join(
                f"'{utils.escape_sql_literal(value)}'"
                for value in load.replace_values
            )
            condition = f"{column} IN ({values})"
            if load.replace_from:
                # A full reload also clears values that Walmart deleted.
                condition = (
                    f"{column} >= "
                    f"'{utils.escape_sql_literal(min(load.replace_values))}'"
                )
            scope = f"{len(load.replace_values)} {shared_table.replace_by} value(s)"
        names = [column.snowflake_name for column in load.columns]
        selects = [column.select for column in load.columns]
        if shared_table.keep_raw:
            names.append(_schema.RAW_NAME)
            selects.append(_schema.RAW_SELECT)
        versions = {
            "versions_table": self._feed.versions_table,
            "table": shared_table.snowflake_table,
            "table_version": str(load.table_version),
        }
        # DDL commits an open transaction, so the table exists before BEGIN.
        self.execute_domain_script("create_loaded_versions", versions)
        try:
            self.execute_domain_script(
                "delete_rows",
                {
                    "table_name": shared_table.snowflake_qualified_table,
                    "condition": condition,
                },
            )
            self._check_newest(shared_table, load, versions)
            responses = self.execute_domain_script(
                "copy_staged",
                {
                    "table_name": shared_table.snowflake_qualified_table,
                    "stage_name": shared_table.stage,
                    "run_path": load.run_path,
                    "table_version": str(load.table_version),
                    "column_names": ", ".join(names),
                    "column_selects": ",\n        ".join(selects),
                },
            )
            files, rows_loaded = _copy_results(responses)
            if files != load.file_count:
                raise RuntimeError(
                    f"The COPY loaded {files} of {load.file_count} staged "
                    f"file(s). The load rolls back the DELETE."
                )
            self.execute_domain_script("record_loaded_version", versions)
            self._connection.commit()
        except Exception:
            self._roll_back()
            raise
        database = self._connection.database or "<database unset>"
        self._logger.info(
            f"Replaced {scope} of "
            f"{database}.{shared_table.snowflake_qualified_table}: "
            f"{'unknown' if rows_loaded is None else rows_loaded} row(s) loaded"
        )
        return rows_loaded

    def _match_types(
        self,
        shared_table: _constants.SharedTable,
        columns: tuple[_schema.Column, ...],
        existing: dict[str, _schema.ColumnType],
    ) -> None:
        """Widens columns for bigger numbers. Any other type change raises.

        It runs before any DELETE, so a conflict leaves the table as it was.
        """
        table_name = shared_table.snowflake_qualified_table
        widen, conflicts = [], []
        for column in columns:
            current = existing.get(column.name.upper())
            change = (
                "same"
                if current is None
                else (_schema.type_change(column, current))
            )
            if change == "widen":
                widen.append(column)
            elif change == "conflict" and current is not None:
                conflicts.append(
                    f"{column.snowflake_name} is {_schema.describe(current)}, "
                    f"Walmart now sends {column.snowflake_type}"
                )
        if conflicts:
            raise ValueError(
                f"{table_name}: loading would round or change values. "
                f"{'. '.join(conflicts)}. Nothing was deleted or loaded."
            )
        for column in widen:
            self.execute_domain_script(
                "alter_column_type",
                {
                    "table_name": table_name,
                    "column_name": column.snowflake_name,
                    "column_type": column.snowflake_type,
                },
            )
            self._logger.warning(
                f"Widened {table_name}.{column.snowflake_name} to "
                f"{column.snowflake_type}."
            )

    def _roll_back(self) -> None:
        """A rollback that logs its own failure, so the first error stays."""
        try:
            self._connection.rollback()
        except snowflake_errors.Error as error:
            self._logger.error(
                f"The rollback failed: {type(error).__name__}, query id "
                f"{error.sfqid}"
            )

    def _check_newest(
        self,
        shared_table: _constants.SharedTable,
        load: StagedLoad,
        versions: dict[str, str],
    ) -> None:
        """Raises an error if the versions table has a newer version.

        The DELETE waits for a concurrent load, so the read sees its version.
        """
        recorded = self.execute_domain_script(
            "select_recorded_version", versions
        )
        newest = recorded[-1][0] if recorded and recorded[-1] else None
        if newest is not None and int(newest) > load.table_version:
            raise RuntimeError(
                f"{shared_table.snowflake_qualified_table} has version "
                f"{newest}. This run staged version {load.table_version}. "
                f"The load rolls back. Run the whole job again."
            )

    def _run_on_versions(
        self, file_stem: str, field_mapping: dict[str, str]
    ) -> list[Any]:
        """The script's results, after the versions table exists."""
        mapping = {
            "versions_table": self._feed.versions_table,
            **field_mapping,
        }
        self.execute_domain_script("create_loaded_versions", mapping)
        return self.execute_domain_script(file_stem, mapping)

    def _check_feed(
        self, shared_table: _constants.SharedTable
    ) -> _constants.Feed:
        """The client's feed. An error if the table belongs to another feed.

        A mismatch would load one country's rows into the other's schema.
        """
        if shared_table.feed != self._feed:
            raise ValueError(
                f"{shared_table.table} belongs to feed "
                f"{shared_table.feed.code!r}, not {self._feed.code!r}."
            )
        return self._feed

    @property
    def _schema_name(self) -> str:
        return self._feed.schema_name

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME


def _copy_results(responses: list[Any]) -> tuple[int, Optional[int]]:
    """The files and rows that the COPY loaded. Other rows have one column."""
    counts = [
        row[_COPY_ROWS_LOADED_INDEX]
        for row in responses
        if isinstance(row, tuple)
        and len(row) > _COPY_ROWS_LOADED_INDEX
        and isinstance(row[_COPY_ROWS_LOADED_INDEX], int)
    ]
    return len(counts), sum(counts) if counts else None
