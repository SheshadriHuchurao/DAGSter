"""A SQLite manifest that runs the real scripts, translated by sqlglot.
SQLite has no MERGE, so the first matching `WHEN` clause runs."""

import logging
import pathlib
import re
import sqlite3
from typing import Any, Final, Optional, cast
from unittest import mock

import sqlglot

from sharkninja.common import snowflake as sn_snowflake
from sharkninja.vendor_email import _manifest

_SQL: Final = pathlib.Path(_manifest.__file__).parent / "sql"
# SQLite's DISTINCT aggregates take one argument, so LISTAGG(DISTINCT x,
# ' ') runs as this aggregate instead.
_DISTINCT_LIST: Final = re.compile(r"GROUP_CONCAT\(DISTINCT (\w+), ' '\)")
# SQLite compares timestamps as text: `T` sorts after the space that its
# date functions write, so a compared column is normalised the same way.
_COMPARED_RECEIVED_AT: Final = re.compile(r"\breceived_at\b(?=\)?\s*[<>])")
# sqlglot writes Snowflake's DATEADD on a timestamp as DATE(...), which
# drops the time of day.
_DAY_CUTOFF: Final = "DATE(CURRENT_TIMESTAMP"
_JOINED: Final = (
    "FROM manifest AS target, ({source}) AS source "
    "WHERE target.attachment_key = source.attachment_key"
)


class Client(sn_snowflake.BaseClient):
    """A Snowflake client whose domain scripts run in SQLite."""

    def __init__(self) -> None:
        super().__init__(logging.getLogger(__name__), mock.MagicMock())
        self.connection = sqlite3.connect(":memory:")
        self.connection.row_factory = sqlite3.Row
        # Typeshed types an aggregate's values as int. These values are text.
        self.connection.create_aggregate(
            "distinct_list", 1, cast(Any, _DistinctList)
        )

    def create_and_set_schema(self) -> None:
        """Nothing to select in SQLite."""

    def execute_domain_script(
        self, file_stem: str, field_mapping: Optional[dict[str, str]] = None
    ) -> list[dict[Any, Any] | tuple[Any, ...]]:
        """Runs one of the domain's scripts, returning its rows."""
        script = (_SQL / f"{file_stem}.sql").read_text(encoding="utf-8")
        # SQLite has no timestamp type: a cast would make `2026-...` 2026.
        rendered = (
            script.format_map(field_mapping or {})
            .replace("::TIMESTAMP_TZ", "")
            .replace("::DATE", "")
        )
        if file_stem == "set_lock_timeout":
            # SQLite has no lock timeout.
            return []
        if file_stem == "merge_manifest_row":
            self._merge(rendered)
            return []
        rows: list[dict[Any, Any] | tuple[Any, ...]] = []
        for statement in sqlglot.transpile(
            rendered, read="snowflake", write="sqlite"
        ):
            query = _COMPARED_RECEIVED_AT.sub(
                "DATETIME(received_at)",
                _DISTINCT_LIST.sub(r"DISTINCT_LIST(\1)", statement),
            ).replace(_DAY_CUTOFF, "DATETIME(CURRENT_TIMESTAMP")
            rows = [tuple(row) for row in self.connection.execute(query)]
        return rows

    def row(self, key: str) -> dict[str, Any]:
        """One delivery's manifest row."""
        found = self.connection.execute(
            "SELECT * FROM manifest WHERE attachment_key = ?", (key,)
        ).fetchone()
        assert found is not None, key
        return dict(found)

    @property
    def _schema_name(self) -> str:
        """SQLite has one schema."""
        return "main"

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        """The vendor_email scripts."""
        return _SQL

    def _merge(self, rendered: str) -> None:
        """Applies the first clause of a MERGE whose match and condition
        hold."""
        merge = sqlglot.parse_one(rendered, read="snowflake")
        source = merge.args["using"].this.sql("sqlite")
        joined = _JOINED.format(source=source)
        matched = self._exists(f"SELECT 1 {joined}")
        for when in merge.args["whens"].expressions:
            if bool(when.args.get("matched")) != matched:
                continue
            condition = when.args.get("condition")
            if condition is not None and not self._exists(
                f"SELECT 1 {joined} AND ({condition.sql('sqlite')})"
            ):
                continue
            self.connection.execute(
                _statement(when.args["then"], source, joined)
            )
            return

    def _exists(self, query: str) -> bool:
        """Whether a query returns a row."""
        return self.connection.execute(query).fetchone() is not None


class _DistinctList:
    """LISTAGG(DISTINCT value, ' ') as a SQLite aggregate."""

    def __init__(self) -> None:
        self.values: list[str] = []

    def step(self, value: Optional[str]) -> None:
        """Adds a value that is not None and not already in the list."""
        if value is not None and value not in self.values:
            self.values.append(value)

    def finalize(self) -> str:
        """The values, space-separated."""
        return " ".join(self.values)


def _statement(then: sqlglot.exp.Expression, source: str, joined: str) -> str:
    """A MERGE clause's action as SQLite runs it."""
    if isinstance(then, sqlglot.exp.Insert):
        columns = ", ".join(
            column.sql("sqlite") for column in then.this.expressions
        )
        values = ", ".join(
            value.sql("sqlite") for value in then.expression.expressions
        )
        return (
            f"INSERT INTO manifest ({columns}) "
            f"SELECT {values} FROM ({source}) AS source"
        )
    assignments = ", ".join(
        assignment.sql("sqlite") for assignment in then.expressions
    )
    return f"UPDATE manifest AS target SET {assignments} " + joined.replace(
        "manifest AS target, ", "", 1
    )
