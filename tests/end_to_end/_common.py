"""In this module is code shared across this package."""

from typing import Optional, cast

import snowflake.connector

from sharkninja.common import division


def set_schema(
    cursor: snowflake.connector.cursor.SnowflakeCursor,
    domain_name: division.DomainName,
) -> None:
    """Sets the schema for a Snowflake cursor."""
    cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {domain_name};")
    cursor.execute(f"USE SCHEMA {domain_name};")


class TableHandler:
    """Runs queries against a table.

    Methods:
        drop_table
        examine_table
    """

    def __init__(
        self,
        cursor: snowflake.connector.cursor.SnowflakeCursor,
        table: division.DataSetName | str,
        condition: str = "",
    ) -> None:
        self._cursor = cursor
        self._table = table
        self._condition = condition

    def drop_table(self) -> None:
        """Drops the table."""
        try:
            self._cursor.execute(f"DROP TABLE IF EXISTS {self._table};")
        except snowflake.connector.errors.ProgrammingError:
            pass

    def assert_table_has_expected_count(
        self,
        expected_count: int,
        primary_key: Optional[tuple[str, ...]] = None,
    ) -> None:
        """Verifies that the table has the expected row count ...

        and, optionally, that its primary key is valid.
        """
        actual_row_count = self._get_row_count()
        assert actual_row_count == expected_count, actual_row_count
        if primary_key:
            distinct_value_count = self._get_distinct_value_count(primary_key)
            assert (
                distinct_value_count == actual_row_count
            ), distinct_value_count

    def _get_row_count(self) -> int:
        """Returns the number of rows in the table."""
        self._cursor.execute(
            f"""
            select count(1)
              from {self._table}
              {self._condition};
            """
        )
        return self._extract_count()

    def _get_distinct_value_count(self, column_names: tuple[str, ...]) -> int:
        """Returns the number of rows having distinct values."""
        formatted = ", ".join(column_names)
        # `COUNT(DISTINCT ...)` doesn't return the full number if some
        # of the columns contain `NULL`, ergo the use of `GROUP BY`.
        self._cursor.execute(
            f"""
            WITH base AS (
                SELECT 1
                  FROM {self._table}
                  {self._condition}
                  GROUP BY {formatted}
            )
            SELECT
                COUNT(1)
              FROM base;
            """
        )
        return self._extract_count()

    def _extract_count(self) -> int:
        row = cast(tuple[int], self._cursor.fetchone())
        return row[0]
