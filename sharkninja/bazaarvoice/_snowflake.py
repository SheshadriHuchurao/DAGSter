"""Snowflake helper for the Bazaarvoice reviews pipeline."""

import datetime
import itertools
import pathlib
import tempfile
from typing import Any, Final, Iterable, Sequence

from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

from . import _constants

_SQL_DIR_NAME = "sql"
# COPY returns one row per file. rows_loaded is the fourth column. A COPY
# that finds no file returns one row with a status message only.
_COPY_ROWS_LOADED_INDEX: Final = 3
# Snowflake reads a backslash in a string literal as an escape.
_BACKSLASH: Final = "\\"

_Row = dict[Any, Any] | tuple[Any, ...]


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for Bazaarvoice reviews."""

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA_NAME

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME

    def create_tables(self, region: _constants.Region) -> None:
        """Creates the region's target and landing tables if absent. Then it
        adds each column that an older target table does not have."""
        self.execute_domain_script(
            "create_table",
            {
                "schema_name": _constants.SCHEMA_NAME,
                "table_name": region.table,
                "landing_table_name": region.landing_table,
            },
        )
        self.execute_domain_script(
            "add_removed_at_column", {"table_name": region.table}
        )

    def copy_into_landing_table(
        self, region: _constants.Region, stage_path: str, run_id: str
    ) -> int:
        """The number of rows copied into the landing table from the JSON
        files under one path of the region's stage."""
        key_id, secret_key = self._get_aws_credentials()
        rows = self.execute_domain_script(
            "copy_into_landing",
            {
                "landing_table_name": region.landing_table,
                "stage_name": region.stage,
                "stage_path": stage_path,
                "run_id": utils.escape_sql_literal(run_id),
                "key_id": key_id,
                "secret_key": secret_key,
            },
        )
        return sum(
            int(_cell(row, _COPY_ROWS_LOADED_INDEX))
            for row in rows
            if len(row) > _COPY_ROWS_LOADED_INDEX
        )

    def merge_into_table(
        self, region: _constants.Region, run_id: str
    ) -> tuple[int, int]:
        """The rows inserted and the rows updated when this run's landing
        rows merge into the target table."""
        rows = self.execute_domain_script(
            "merge_into_table",
            {
                "table_name": region.table,
                "landing_table_name": region.landing_table,
                "run_id": utils.escape_sql_literal(run_id),
            },
        )
        last_row = _last_row(rows, "merge_into_table")
        return int(_cell(last_row, 0)), int(_cell(last_row, 1))

    def clear_landing_table(
        self, region: _constants.Region, run_id: str
    ) -> None:
        """Deletes this run's landing rows, plus anything a crash left."""
        self.execute_domain_script(
            "clear_landing",
            {
                "landing_table_name": region.landing_table,
                "run_id": utils.escape_sql_literal(run_id),
                "retention_days": str(_constants.LANDING_RETENTION_DAYS),
            },
        )

    def select_page_review_counts(
        self, region: _constants.Region
    ) -> dict[str, int]:
        """The rows on each product page that are not flagged as removed,
        keyed by the upper-case product id."""
        with tempfile.TemporaryFile() as spool:
            result = self.stream_domain_query(
                "select_page_review_counts",
                {"table_name": region.table},
                batch_size=_constants.PAGE_COUNT_BATCH_SIZE,
                spool=spool,
            )
            return {
                str(page_id): int(review_count)
                for batch in result.batches
                for page_id, review_count in batch
            }

    def select_current_time(self) -> datetime.datetime:
        """The current time on the Snowflake clock, which sets _loaded_at."""
        rows = self.execute_domain_script("select_current_time", {})
        current_time = _cell(_last_row(rows, "select_current_time"), 0)
        if not isinstance(current_time, datetime.datetime):
            raise RuntimeError(
                f"Snowflake returned {current_time!r} as the current time"
            )
        return current_time

    def stage_removed_reviews(
        self,
        region: _constants.Region,
        run_id: str,
        checked_before: datetime.datetime,
    ) -> int:
        """The number of rows that this run found missing from the pages it
        pulled in full. The rows wait in a session table for the flag."""
        if checked_before.tzinfo is None:
            raise ValueError("checked_before must be timezone-aware")
        rows = self.execute_domain_script(
            "stage_removed_reviews",
            {
                "table_name": region.table,
                "landing_table_name": region.landing_table,
                "removed_table_name": region.removed_table,
                "run_id": utils.escape_sql_literal(run_id),
                "checked_before": checked_before.astimezone(
                    datetime.UTC
                ).isoformat(),
            },
        )
        return int(_cell(_last_row(rows, "stage_removed_reviews"), 0))

    def select_staged_removals(
        self, region: _constants.Region
    ) -> list[_constants.ReviewKey]:
        """The rows that stage_removed_reviews listed in this session, with
        the SKU spelled as the catalog spells it."""
        with tempfile.TemporaryFile() as spool:
            result = self.stream_domain_query(
                "select_staged_removals",
                {"removed_table_name": region.removed_table},
                batch_size=_constants.PAGE_COUNT_BATCH_SIZE,
                spool=spool,
            )
            return [
                (str(review_id), str(product_id), str(reference_sku))
                for batch in result.batches
                for review_id, product_id, reference_sku in batch
            ]

    def unstage_removals(
        self,
        region: _constants.Region,
        rows: Iterable[_constants.ReviewKey],
    ) -> int:
        """The number of rows removed from the list that the flag reads."""
        removed = 0
        for batch in itertools.batched(
            sorted(rows), _constants.UNSTAGE_BATCH_SIZE
        ):
            result = self.execute_domain_script(
                "unstage_removals",
                {
                    "removed_table_name": region.removed_table,
                    "values": ", ".join(_values_row(row) for row in batch),
                },
            )
            removed += int(_cell(_last_row(result, "unstage_removals"), 0))
        return removed

    def flag_removed_reviews(self, region: _constants.Region) -> int:
        """The number of rows flagged as removed from their page. It must run
        in the session that staged them."""
        rows = self.execute_domain_script(
            "flag_removed_reviews",
            {
                "table_name": region.table,
                "removed_table_name": region.removed_table,
            },
        )
        return int(_cell(_last_row(rows, "flag_removed_reviews"), 0))


def _last_row(rows: Sequence[_Row], script: str) -> _Row:
    """The final result row of a script, which holds its counts."""
    if not rows:
        raise RuntimeError(f"Snowflake returned no result row for {script}")
    return rows[-1]


def _values_row(row: _constants.ReviewKey) -> str:
    """One row of a VALUES list, with each value escaped. Snowflake reads a
    backslash in a literal as an escape, so the client doubles it first."""
    escaped = (
        utils.escape_sql_literal(value.replace(_BACKSLASH, _BACKSLASH * 2))
        for value in row
    )
    return "(" + ", ".join(f"'{value}'" for value in escaped) + ")"


def _cell(row: _Row, index: int) -> Any:
    """One value of a result row, by position."""
    values = list(row.values()) if isinstance(row, dict) else row
    return values[index]
