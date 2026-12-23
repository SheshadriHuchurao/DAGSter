"""Snowflake helper operations for TikTok Shop assets."""

from __future__ import annotations

import datetime
import pathlib
from typing import Any, NamedTuple, Optional

from dagster_aws import s3

from sharkninja.common import utils as common_utils

from .. import _snowflake

# Ordering of the detail backlog, shared by the gated and ungated shapes:
# never-fetched first, then the longest-unrefreshed, and within the
# never-fetched tier the oldest activity first. See
# :meth:`SnowflakeOps.items_needing_detail` for why that order matters.
_BACKLOG_ORDER_BY = (
    "ORDER BY fetched_at ASC NULLS FIRST, "
    "CASE WHEN fetched_id IS NULL THEN moved END ASC, "
    "moved DESC "
)


class _BacklogSql(NamedTuple):
    """The SQL fragments one detail backlog question is assembled from."""

    id_expr: str
    date_expr: str
    activity_cte: str
    fetched: str
    stale: str


class SnowflakeOps:
    """Convenience wrapper around Snowflake operations.

    Bundles a Dagster context and Snowflake connection so that individual
    operations require fewer arguments.
    """

    def __init__(self, context, connection) -> None:
        self._context = context
        self._connection = connection
        self._client = _snowflake.Client(context.log, connection)
        # Set by :meth:`items_needing_detail` when a tier gate is in play: how
        # many items the backlog held before the gate narrowed it.
        self.tier_unfiltered: Optional[int] = None
        # The day the tier window was anchored on -- the newest day the list
        # table holds. Callers compare it against today to tell a quiet shop
        # apart from a list pipeline that has stopped delivering.
        self.tier_anchor: Optional[datetime.date] = None

    def create_table(self, table_name: str, column_name: str) -> None:
        """Create a table in Snowflake using the project client."""
        self._client.create_table(table_name, column_name)

    def latest_dated_row(
        self,
        table_name: str,
        *,
        column_name: str,
        date_key: str,
    ) -> Optional[datetime.date]:
        """The newest day a dated table holds, or ``None`` if it holds none.

        An absent table reports ``None`` rather than raising, because the
        pipeline creates its table downstream of the download. That is also
        what distinguishes a first load from a routine incremental one.
        """

        if not self._table_exists(table_name):
            return None
        row = (
            self._connection.cursor()
            .execute(
                f"SELECT MAX({column_name}:{date_key}::DATE) FROM {table_name}"
            )
            .fetchone()
        )
        return row[0] if row else None

    def table_exists(self, table_name: str) -> bool:
        """Whether the table is already present in Snowflake.

        A missing table is the normal first-run state, not an error, and it
        separates "the pipeline that fills this has never completed" from "it
        completed and wrote nothing", which need opposite responses.
        """

        return self._table_exists(table_name)

    def items_needing_detail(
        self, backlog: _snowflake.DetailBacklog, limit: int
    ) -> list[str]:
        """The items a detail run owes work for, most outstanding first.

        An item qualifies when it has never been fetched, or when its own
        detail row predates its latest activity by less than the settling
        period. The comparison is per item, not against a table-wide watermark,
        which is what makes ``limit`` safe: items that did not fit qualify
        again next run, where a watermark would jump to today and abandon them.

        Ordering (:data:`_BACKLOG_ORDER_BY`) puts never-fetched items first,
        then the longest-unrefreshed; ordering by activity alone would starve
        the backlog, since the items that requalify nightly nearly fill the cap
        by themselves. Within the never-fetched tier the oldest activity goes
        first, because ``backfill_since`` advances daily and an item near the
        horizon leaves the window for good.

        A ``tier`` gate is not part of that ordering: items it rejects are
        excluded outright until they go active again, not deferred.
        """

        sql = self._backlog_sql(backlog)
        if backlog.tier is not None:
            return self._gated_item_ids(backlog, sql, limit)
        rows = (
            self._connection.cursor()
            .execute(
                f"{sql.activity_cte}"
                "), fetched AS ("
                f"  {sql.fetched}"
                "), backlog AS ("
                "  SELECT a.item_id AS item_id, a.moved AS moved,"
                "         f.item_id AS fetched_id,"
                "         f.fetched_at AS fetched_at"
                "  FROM activity a"
                "  LEFT JOIN fetched f ON f.item_id = a.item_id"
                f"  WHERE {sql.stale}"
                ") "
                "SELECT item_id FROM backlog "
                f"{_BACKLOG_ORDER_BY}"
                f"LIMIT {int(limit)}"
            )
            .fetchall()
        )
        return [row[0] for row in rows if row and row[0]]

    def conversations_needing_messages(
        self, backlog: _snowflake.MessageBacklog, limit: int
    ) -> list[str]:
        """The conversations whose newest message is not stored, newest first.

        A conversation's messages are written only when its whole walk
        succeeds, so a walk that failed part-way leaves nothing behind and
        this one question covers "never walked", "moved since" and "walked
        but failed" alike. See ``sql/select_conversations_needing_messages``.
        """

        rows = self._client.select_conversations_needing_messages(
            backlog,
            limit,
            detail_table_exists=self.table_exists(backlog.detail_table),
        )
        return [
            str(value)
            for value in (_first_value(row) for row in rows)
            if value
        ]

    def _backlog_sql(self, backlog: _snowflake.DetailBacklog) -> _BacklogSql:
        """The fragments both backlog shapes are built from."""

        id_expr = f"{backlog.keys.column_name}:{backlog.keys.id_key}::STRING"
        date_expr = f"{backlog.keys.column_name}:{backlog.keys.date_key}::DATE"
        detail_id_expr = (
            f"{backlog.detail_column}:{backlog.detail_id_key}::STRING"
        )
        since = common_utils.escape_sql_literal(
            backlog.backfill_since.isoformat()
        )
        return _BacklogSql(
            id_expr=id_expr,
            date_expr=date_expr,
            activity_cte=(
                "WITH activity AS ("
                f"  SELECT {id_expr} AS item_id, MAX({date_expr}) AS moved"
                f"  FROM {backlog.list_table}"
                f"  WHERE {date_expr} >= '{since}'"
                f"    AND {id_expr} IS NOT NULL"
                "   GROUP BY 1"
            ),
            fetched=(
                f"SELECT {detail_id_expr} AS item_id, "
                "MAX(_loaded_at)::DATE AS fetched_at "
                f"FROM {backlog.detail_table} GROUP BY 1"
                if self.table_exists(backlog.detail_table)
                else (
                    "SELECT NULL AS item_id, NULL::DATE AS fetched_at "
                    "WHERE 1 = 0"
                )
            ),
            stale=(
                "(f.item_id IS NULL OR f.fetched_at < "
                f"DATEADD(day, {int(backlog.settle_days)}, a.moved))"
            ),
        )

    def _gated_item_ids(
        self,
        backlog: _snowflake.DetailBacklog,
        sql: _BacklogSql,
        limit: int,
    ) -> list[str]:
        """The backlog narrowed to the items the tier gate admits.

        The window is anchored on the list table's own newest day rather than
        on ``CURRENT_DATE()``; see
        :class:`~sharkninja.tiktok_shop._snowflake.TierGate` for why the
        difference is not cosmetic.
        """

        assert backlog.tier is not None
        self.tier_anchor = self.latest_dated_row(
            backlog.list_table,
            column_name=backlog.keys.column_name,
            date_key=backlog.keys.date_key,
        )
        if self.tier_anchor is None:
            # No dated rows, so no window to score against -- return empty
            # rather than query against a NULL anchor.
            return []
        # ``COUNT(*) OVER ()`` is evaluated over the whole backlog, before the
        # gate narrows it in the outer query, so one pass yields both numbers.
        # A separate count would double the cost of the domain's most
        # expensive query for one log line.
        rows = (
            self._connection.cursor()
            .execute(
                f"{sql.activity_cte}"
                f"{self._tier_cte(backlog, sql)}"
                "), fetched AS ("
                f"  {sql.fetched}"
                "), backlog AS ("
                "  SELECT a.item_id AS item_id, a.moved AS moved,"
                "         f.item_id AS fetched_id,"
                "         f.fetched_at AS fetched_at,"
                "         t.gmv_w AS gmv_w, t.views_w AS views_w,"
                "         COUNT(*) OVER () AS ungated_total"
                "  FROM activity a"
                "  LEFT JOIN tier t ON t.item_id = a.item_id"
                "  LEFT JOIN fetched f ON f.item_id = a.item_id"
                f"  WHERE {sql.stale}"
                ") "
                "SELECT item_id, ungated_total FROM backlog "
                "WHERE (gmv_w > 0 OR views_w > "
                f"{int(backlog.tier.min_views)}) "
                f"{_BACKLOG_ORDER_BY}"
                f"LIMIT {int(limit)}"
            )
            .fetchall()
        )
        if rows:
            self.tier_unfiltered = rows[0][1]
        else:
            # No rows means the single pass carried no ungated count out. That
            # is the case most worth reporting, so pay for the extra query.
            self.tier_unfiltered = self._ungated_backlog_size(sql)
        return [row[0] for row in rows if row and row[0]]

    def _tier_cte(
        self, backlog: _snowflake.DetailBacklog, sql: _BacklogSql
    ) -> str:
        """The scoring window the gate reads, anchored on the list table."""

        assert backlog.tier is not None and self.tier_anchor is not None
        anchor = common_utils.escape_sql_literal(self.tier_anchor.isoformat())
        # TRY_ on both halves of the predicate. A hard cast fails the whole
        # backlog query, and the detail asset with it, on one unparseable
        # value in one row of one shop's list table.
        views_expr = (
            "TRY_TO_NUMBER("
            f"{backlog.keys.column_name}:{backlog.tier.views_key}::STRING)"
        )
        gmv_expr = (
            "TRY_TO_DOUBLE("
            f"{backlog.keys.column_name}:{backlog.tier.gmv_key}::STRING)"
        )
        # ``window_days`` counts days inclusive of the anchor, so the offset
        # is one less than the count: 2 means the anchor day and the one
        # before it.
        offset = max(0, int(backlog.tier.window_days) - 1)
        return (
            "), tier AS ("
            f"  SELECT {sql.id_expr} AS item_id, "
            f"         SUM(COALESCE({views_expr}, 0)) AS views_w, "
            f"         SUM(COALESCE({gmv_expr}, 0)) AS gmv_w "
            f"  FROM {backlog.list_table} "
            f"  WHERE {sql.date_expr} >= "
            f"        DATEADD(day, -{offset}, '{anchor}'::DATE) "
            f"    AND {sql.id_expr} IS NOT NULL "
            "   GROUP BY 1"
        )

    def _ungated_backlog_size(self, sql: _BacklogSql) -> Optional[int]:
        """How large the backlog is before any tier gate narrows it."""

        row = (
            self._connection.cursor()
            .execute(
                f"{sql.activity_cte}"
                "), fetched AS ("
                f"  {sql.fetched}"
                ") "
                "SELECT COUNT(*) FROM activity a "
                "LEFT JOIN fetched f ON f.item_id = a.item_id "
                f"WHERE {sql.stale}"
            )
            .fetchone()
        )
        return row[0] if row else None

    def latest_epoch_second(
        self,
        table_name: str,
        *,
        column_name: str,
        time_key: str,
    ) -> Optional[int]:
        """The newest epoch second a table holds, or ``None`` for none at all.

        An absent table reports ``None`` rather than raising, for the reason
        :meth:`latest_dated_row` gives. A table with no such timestamp reports
        ``None`` too, and callers read both the same way: no watermark to
        resume from, so take the full history.
        """

        if not self._table_exists(table_name):
            return None
        row = (
            self._connection.cursor()
            .execute(
                f"SELECT MAX({column_name}:{time_key}::NUMBER) "
                f"FROM {table_name}"
            )
            .fetchone()
        )
        return int(row[0]) if row and row[0] is not None else None

    def _table_exists(self, table_name: str) -> bool:
        """Whether the table is already present in Snowflake.

        A missing table is the normal first-run state, not an error.
        """

        schema_name, _, bare_table = table_name.partition(".")
        row = (
            self._connection.cursor()
            .execute(
                "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE "
                "TABLE_SCHEMA = "
                f"'{common_utils.escape_sql_literal(schema_name)}'"
                " AND TABLE_NAME = "
                f"'{common_utils.escape_sql_literal(bare_table)}'"
            )
            .fetchone()
        )
        return bool(row and row[0])

    def create_stage(
        self,
        tiktok_s3_resource: s3.S3Resource,
        stage_name: str,
        s3_prefix: str,
    ) -> str:
        """Create a Snowflake stage pointing at the provided S3 prefix."""
        self._client.create_stage_custom(
            tiktok_s3_resource, pathlib.Path(s3_prefix), stage_name
        )
        return stage_name

    def truncate_table(self, table_name: str) -> None:
        """Truncate a Snowflake table."""
        self._context.log.info("Truncating %s", table_name)
        self._connection.cursor().execute(
            f"TRUNCATE TABLE IF EXISTS {table_name}"
        )

    def copy_into_table(
        self,
        table_name: str,
        stage_name: str,
        column_name: str = "order_data",
    ) -> None:
        """Copy data from a stage into a Snowflake table."""
        self._client.copy_into_table(table_name, stage_name, column_name)

    def atomic_copy_into_table(
        self,
        table_name: str,
        stage_name: str,
        column_name: str = "order_data",
        unique_key: str | None = None,
    ) -> None:
        """Rebuild a Snowflake table from staged S3 data with an atomic swap.

        The staged data is copied into a ``__STAGING`` table, then swapped into
        the live table with a single ``INSERT OVERWRITE`` so the table is never
        left empty or partially loaded if a run fails midway. When
        ``unique_key`` is given, the swap keeps only the freshest row per key
        so duplicates caught mid-pagination are never committed.
        """
        staging_table = f"{table_name}__STAGING"
        self._context.log.info(
            "Atomically rebuilding %s via %s", table_name, staging_table
        )
        self._client.atomic_copy_into_table(
            table_name, stage_name, column_name, unique_key
        )

    def merge_into_table(
        self,
        table_name: str,
        stage_name: str,
        *,
        column_name: str,
        unique_key: str,
    ) -> None:
        """Merge staged data into a Snowflake table using the unique key."""
        self._context.log.info(
            "Merging into %s on %s:%s",
            table_name,
            column_name,
            unique_key,
        )
        self._client.merge_into_table(
            table_name, stage_name, column_name, unique_key
        )

    def merge_dated_into_table(
        self,
        table_name: str,
        stage_name: str,
        *,
        column_name: str,
        keys: _snowflake.DatedMergeKeys,
    ) -> None:
        """Merge staged data into a table keyed by entity and day."""
        self._context.log.info(
            "Merging into %s on %s:(%s, %s)",
            table_name,
            column_name,
            keys.unique_key,
            keys.date_key,
        )
        self._client.merge_dated_into_table(
            table_name, stage_name, column_name, keys
        )

    def delete_recent_rows(
        self,
        table_name: str,
        *,
        column_name: str,
        date_key: str,
        lookback_days: int,
    ) -> None:
        """Delete rows from a Snowflake table where the date is recent."""
        self._context.log.info(
            "Deleting rows from %s where %s:%s >= %s days ago",
            table_name,
            column_name,
            date_key,
            lookback_days,
        )
        self._connection.cursor().execute(
            f"DELETE FROM {table_name} "
            f"WHERE {column_name}:{date_key}::DATE "
            f">= DATEADD('day', -{lookback_days}, CURRENT_DATE())"
        )

    def count_duplicates(
        self,
        table_name: str,
        *,
        column_name: str,
        unique_key: str,
    ) -> int:
        """Count surplus rows beyond one per unique key in a Snowflake table."""
        cursor = self._connection.cursor().execute(
            f"SELECT COUNT(*) - COUNT(DISTINCT {column_name}:{unique_key}::STRING) "
            f"FROM {table_name} "
            f"WHERE {column_name}:{unique_key} IS NOT NULL"
        )
        assert cursor is not None
        row = cursor.fetchone()
        return int(row[0]) if row and row[0] is not None else 0

    def row_count(self, table_name: str) -> int:
        """The number of rows a Snowflake table holds.

        Read after a load so the run reports what actually landed in the
        destination. Counted with a query rather than from the load's own
        result because the load runs a multi-statement script whose returned
        rows vary by statement, which makes the count ambiguous to read back.
        """
        cursor = self._connection.cursor().execute(
            f"SELECT COUNT(*) FROM {table_name}"
        )
        assert cursor is not None
        row = cursor.fetchone()
        return int(row[0]) if row and row[0] is not None else 0


def _first_value(row: dict[Any, Any] | tuple[Any, ...]) -> Any:
    """A result row's first column, whichever shape the driver returned.

    Rows read back through a domain script are tuples or dicts depending on
    the cursor class, so indexing one positionally would work in one
    environment and fail in the other.
    """

    values = list(row.values()) if isinstance(row, dict) else list(row)
    return values[0] if values else None


def execute_sql_file(cursor, sql_path: pathlib.Path) -> None:
    """Execute SQL statements from a file."""
    content = sql_path.read_text()
    for stmt in filter(None, (s.strip() for s in content.split(";"))):
        cursor.execute(stmt)
