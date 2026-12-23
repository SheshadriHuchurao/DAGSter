"""Unit tests for the TikTok Shop Snowflake query helpers.

These exercise the generated SQL against a stub cursor. Every other suite
mocks ``SnowflakeOps`` wholesale, so without these the backlog query -- which
decides how many API calls a detail run makes -- is never executed at all.
"""

from __future__ import annotations

import datetime
import pathlib
from typing import Any, Optional
from unittest.mock import MagicMock

import pytest

from sharkninja.tiktok_shop import _snowflake
from sharkninja.tiktok_shop.assets import _snowflake_ops

_BACKLOG = _snowflake.DetailBacklog(
    list_table="SCHEMA.VIDEO_PERFORMANCE",
    detail_table="SCHEMA.VIDEO_PERFORMANCE_DETAIL",
    keys=_snowflake.ActivityKeys(
        column_name="video_performance_data",
        id_key="id",
        date_key="date",
    ),
    detail_column="video_performance_detail_data",
    detail_id_key="video_id",
    backfill_since=datetime.date(2026, 3, 16),
    settle_days=3,
)


def _ops(
    rows: list[tuple[Optional[str], ...]], table_exists: bool = True
) -> tuple[_snowflake_ops.SnowflakeOps, MagicMock]:
    """Ops wired to a stub cursor, plus the cursor for SQL inspection."""

    connection = MagicMock()
    cursor = connection.cursor.return_value
    exists_row = (1 if table_exists else 0,)
    # The first execute is the table-existence probe, the second the backlog.
    cursor.execute.return_value.fetchone.return_value = exists_row
    cursor.execute.return_value.fetchall.return_value = rows
    return _snowflake_ops.SnowflakeOps(MagicMock(), connection), cursor


def _sql(cursor: MagicMock) -> str:
    return cursor.execute.call_args.args[0]


def test_backlog_returns_the_item_ids() -> None:
    ops, _ = _ops([("v1",), ("v2",)])
    assert ops.items_needing_detail(_BACKLOG, 25000) == ["v1", "v2"]


def test_backlog_selects_never_fetched_and_stale_items() -> None:
    """Both halves of the backlog must be expressed in one pass.

    Dropping the null check would never seed a new item; dropping the date
    comparison would never refresh one whose activity moved on.
    """

    ops, cursor = _ops([])
    ops.items_needing_detail(_BACKLOG, 25000)
    sql = _sql(cursor)
    assert "f.item_id IS NULL" in sql
    assert "f.fetched_at < " in sql
    assert "DATEADD(day, 3, a.moved)" in sql


def test_backlog_compares_per_item_not_against_a_table_watermark() -> None:
    """The fetch date must be grouped per item.

    A table-wide MAX(_loaded_at) would jump to today on the first capped run
    and stop every item that did not fit from qualifying again.
    """

    ops, cursor = _ops([])
    ops.items_needing_detail(_BACKLOG, 25000)
    sql = _sql(cursor)
    assert "MAX(_loaded_at)::DATE AS fetched_at" in sql
    assert "FROM SCHEMA.VIDEO_PERFORMANCE_DETAIL GROUP BY 1" in sql


def test_backlog_puts_unfetched_work_before_settling_refreshes() -> None:
    """Ordering by activity alone would starve the backlog.

    Every item active within the settling window requalifies each night, and
    on the largest shops that set alone nearly fills the cap, so never-fetched
    items with older activity would never reach the front.
    """

    ops, cursor = _ops([])
    ops.items_needing_detail(_BACKLOG, 1234)
    sql = _sql(cursor)
    assert (
        "ORDER BY fetched_at ASC NULLS FIRST, "
        "CASE WHEN fetched_id IS NULL THEN moved END ASC, "
        "moved DESC" in sql
    )
    assert "LIMIT 1234" in sql


def test_backlog_takes_expiring_unfetched_items_first() -> None:
    """Never-fetched items are ordered oldest activity first.

    That tier is the only one a delay can cost outright. ``backfill_since``
    moves on a day per run, so an item whose newest activity sits near the
    horizon leaves the window entirely while a capped backlog works towards
    it, and nothing selects it again unless it goes active once more. Rows
    already fetched keep newest-first, where deferring one costs freshness
    rather than the row itself.
    """

    ops, cursor = _ops([])
    ops.items_needing_detail(_BACKLOG, 25000)
    sql = _sql(cursor)
    assert "CASE WHEN fetched_id IS NULL THEN moved END ASC" in sql
    assert sql.index("CASE WHEN fetched_id IS NULL") < sql.index("moved DESC")


def test_backlog_horizon_is_the_backfill_date() -> None:
    ops, cursor = _ops([])
    ops.items_needing_detail(_BACKLOG, 25000)
    assert "'2026-03-16'" in _sql(cursor)


def test_backlog_treats_an_absent_detail_table_as_nothing_fetched() -> None:
    """A missing detail table must not error; every item is then unfetched.

    Joining against a table that does not exist would fail the asset on the
    genuine first load, which is exactly when the backfill matters most.
    """

    ops, cursor = _ops([("v1",)], table_exists=False)
    assert ops.items_needing_detail(_BACKLOG, 25000) == ["v1"]
    sql = _sql(cursor)
    assert "WHERE 1 = 0" in sql
    assert "FROM SCHEMA.VIDEO_PERFORMANCE_DETAIL GROUP BY 1" not in sql


def test_backlog_drops_null_ids() -> None:
    ops, _ = _ops([("v1",), (None,), ("",)])
    assert ops.items_needing_detail(_BACKLOG, 25000) == ["v1"]


# -- the video-detail tier gate ---------------------------------------------
#
# A caller that passes ``tier`` gets a different query shape, not the one
# above with a clause bolted on: a ``tier`` CTE scoring the newest days the
# list table holds, a join onto it, and a filter in the outer query. An item
# the gate rejects is excluded outright rather than deferred, so what these
# pin is which items a night's quota is spent on.

_ANCHOR = datetime.date(2026, 9, 15)


def _gated_backlog(
    *, window_days: int = 2, min_views: int = 100
) -> _snowflake.DetailBacklog:
    """``_BACKLOG`` with a tier gate whose two tunables are overridable."""

    return _snowflake.DetailBacklog(
        list_table="SCHEMA.VIDEO_PERFORMANCE",
        detail_table="SCHEMA.VIDEO_PERFORMANCE_DETAIL",
        keys=_snowflake.ActivityKeys(
            column_name="video_performance_data",
            id_key="id",
            date_key="date",
        ),
        detail_column="video_performance_detail_data",
        detail_id_key="video_id",
        backfill_since=datetime.date(2026, 3, 16),
        settle_days=3,
        tier=_snowflake.TierGate(
            views_key="views",
            gmv_key="gmv:amount",
            min_views=min_views,
            window_days=window_days,
        ),
    )


def _gated_ops(
    rows: list[tuple[object, ...]],
    *,
    anchor: Optional[datetime.date] = _ANCHOR,
    ungated_count: int = 0,
) -> tuple[_snowflake_ops.SnowflakeOps, MagicMock]:
    """Ops whose stub cursor answers each statement the gate issues.

    The gated path runs up to four different statements -- the existence
    probes, the anchor lookup, the selection, and the fallback count -- so
    the single canned ``fetchone`` that ``_ops`` gives every call would hand
    the anchor lookup the existence probe's row and anchor the window on the
    date ``1``.
    """

    connection = MagicMock()
    cursor = connection.cursor.return_value

    def _execute(sql: str) -> MagicMock:
        result = MagicMock()
        if "INFORMATION_SCHEMA.TABLES" in sql:
            result.fetchone.return_value = (1,)
        elif sql.startswith("SELECT MAX("):
            result.fetchone.return_value = (anchor,)
        elif "SELECT COUNT(*) FROM activity" in sql:
            result.fetchone.return_value = (ungated_count,)
        else:
            result.fetchall.return_value = rows
        return result

    cursor.execute.side_effect = _execute
    return _snowflake_ops.SnowflakeOps(MagicMock(), connection), cursor


def _backlog_sql(cursor: MagicMock) -> list[str]:
    """Every statement that scanned the backlog, in the order they ran.

    This is the most expensive query in the domain, so how many times one
    call issues it is itself part of what these tests assert.
    """

    return [
        call.args[0]
        for call in cursor.execute.call_args_list
        if call.args and call.args[0].startswith("WITH activity AS (")
    ]


def test_a_gated_backlog_scores_a_tier_and_filters_on_it() -> None:
    """The gate is a CTE, a join, and an outer filter -- all three or none.

    Scoring the tier without joining it, or joining without filtering, both
    leave a query that runs and returns the whole ungated backlog, which is
    the request volume the gate exists to avoid.
    """

    ops, cursor = _gated_ops([("v1", 9)])
    assert ops.items_needing_detail(_gated_backlog(), 25000) == ["v1"]
    sql = _backlog_sql(cursor)[0]
    assert "), tier AS (" in sql
    assert "LEFT JOIN tier t ON t.item_id = a.item_id" in sql
    assert "WHERE (gmv_w > 0 OR views_w > 100)" in sql
    assert "COUNT(*) OVER () AS ungated_total" in sql
    # GMV arrives as a string in the payload, so it is coerced leniently: a
    # hard ``::DOUBLE`` fails the whole query on one unparseable amount, and
    # a missing metric must score zero rather than NULL out the sum.
    assert "TRY_TO_DOUBLE(video_performance_data:gmv:amount::STRING)" in sql
    assert "SUM(COALESCE(" in sql


def test_a_tier_gate_cannot_be_built_without_a_window() -> None:
    """``window_days`` has no default, and must not acquire one.

    A default would be a silent choice about how many days of history the
    gate scores, which is the number the whole selection turns on.
    """

    with pytest.raises(TypeError):
        _snowflake.TierGate(  # type: ignore[call-arg]
            views_key="views", gmv_key="gmv:amount", min_views=100
        )


def test_an_ungated_backlog_carries_no_trace_of_the_gate() -> None:
    """``tier=None`` must early-return the plain query, not a neutered gate.

    ``sku_performance_detail`` takes this path. A gate accidentally left in
    with a permissive predicate would still cost the extra scan of the list
    table on every run of every shop.
    """

    ops, cursor = _ops([])
    ops.items_needing_detail(_BACKLOG, 25000)
    sql = _sql(cursor)
    for fragment in (
        "tier AS (",
        "LEFT JOIN tier",
        "gmv_w",
        "views_w",
        "ungated_total",
    ):
        assert fragment not in sql, fragment


def test_the_tier_window_is_anchored_on_the_lists_own_newest_day() -> None:
    """The window is measured from the list table, never from today.

    Anchoring on ``CURRENT_DATE()`` reads as equivalent and is not: TikTok
    settles analytics one to two days late, so a window measured from today
    is shorter than it looks and empties entirely once the lag exceeds it --
    and because the gate joins rather than ranks, an empty window selects no
    items at all while the run still materialises green. It also moves the
    selection onto Snowflake's session date, which is America/Los_Angeles
    while the rest of the backlog arithmetic is UTC.
    """

    ops, cursor = _gated_ops([("v1", 9)])
    ops.items_needing_detail(_gated_backlog(), 25000)
    sql = _backlog_sql(cursor)[0]
    window = sql[sql.index("), tier AS (") : sql.index("), fetched AS (")]
    assert "'2026-09-15'::DATE" in window
    assert "CURRENT_DATE" not in window
    # Nor anywhere else in the statement, so the gate cannot pick it up by
    # way of the activity or staleness clauses either.
    assert "CURRENT_DATE" not in sql


def test_the_tier_window_counts_days_inclusive_of_the_anchor() -> None:
    """``window_days=2`` means the anchor day and the one before it.

    An off-by-one here is invisible in review and doubles or halves the
    selection: measured on ``uk_ninja_kitchen``, three days scores 5,202
    items where two scores 3,720.
    """

    ops, cursor = _gated_ops([("v1", 9)])
    ops.items_needing_detail(_gated_backlog(window_days=2), 25000)
    assert "DATEADD(day, -1, '2026-09-15'::DATE)" in _backlog_sql(cursor)[0]


def test_a_one_day_tier_window_scores_only_the_anchor_day() -> None:
    """The narrowest window is an offset of zero, not of one."""

    ops, cursor = _gated_ops([("v1", 9)])
    ops.items_needing_detail(_gated_backlog(window_days=1), 25000)
    assert "DATEADD(day, -0, '2026-09-15'::DATE)" in _backlog_sql(cursor)[0]


def test_the_ungated_total_rides_along_with_the_selection() -> None:
    """One pass yields both numbers when the gate admits anything.

    ``COUNT(*) OVER ()`` is evaluated over the backlog before the outer
    query narrows it, so the count comes back on every selected row. Asking
    for it separately doubled the cost of the domain's most expensive query
    for the sake of one log line.
    """

    ops, cursor = _gated_ops([("v1", 4200), ("v2", 4200)])
    assert ops.items_needing_detail(_gated_backlog(), 25000) == ["v1", "v2"]
    assert ops.tier_unfiltered == 4200
    assert len(_backlog_sql(cursor)) == 1


def test_an_empty_gate_pays_for_a_second_pass_to_report_itself() -> None:
    """Only a gate that admitted nothing buys the count separately.

    With no rows the single pass never carried ``ungated_total`` out, and
    that is the case most worth reporting -- "0 of 4,200" is a gate to look
    at, "0 of 0" is a quiet shop.
    """

    ops, cursor = _gated_ops([], ungated_count=4200)
    assert ops.items_needing_detail(_gated_backlog(), 25000) == []
    assert ops.tier_unfiltered == 4200
    queries = _backlog_sql(cursor)
    assert len(queries) == 2
    assert "SELECT COUNT(*) FROM activity a" in queries[1]


def test_the_anchor_day_is_published_for_the_caller() -> None:
    """The caller compares it against today to explain an empty selection."""

    ops, _ = _gated_ops([("v1", 9)])
    ops.items_needing_detail(_gated_backlog(), 25000)
    assert ops.tier_anchor == _ANCHOR


def test_a_list_with_no_dated_rows_never_runs_the_selection() -> None:
    """No anchor means no window, so there is nothing to select against.

    Falling through would score the window against a NULL anchor, which
    matches nothing and costs the scan anyway.
    """

    ops, cursor = _gated_ops([("v1", 9)], anchor=None)
    assert ops.items_needing_detail(_gated_backlog(), 25000) == []
    assert ops.tier_anchor is None
    assert ops.tier_unfiltered is None
    assert _backlog_sql(cursor) == []


# -- the shared merge script ------------------------------------------------
#
# Four load assets run ``merge_into_table.sql``: orders and returns, which
# carry ``update_time``, and the two per-item detail datasets, which do not.
# The staleness guard has to serve both, so it is pinned here rather than left
# to a reader to infer from the file.


def _merge_sql() -> str:
    """The shared merge template, read from the domain SQL directory."""

    return (
        pathlib.Path(_snowflake.__file__).parent
        / "sql"
        / "merge_into_table.sql"
    ).read_text(encoding="utf-8")


def test_the_merge_never_moves_a_row_backwards_in_time() -> None:
    """Two unserialized runs re-read the same overlap window.

    A slower run holding an older read can land after a faster one, so an
    unconditional ``WHEN MATCHED`` would let the stale copy win.
    """

    sql = _merge_sql()
    assert "WHEN MATCHED AND (" in sql
    assert (
        "source.{column_name}:update_time::NUMBER\n"
        "    >= target.{column_name}:update_time::NUMBER" in sql
    )


def test_a_row_without_an_update_time_still_merges() -> None:
    """The per-item detail datasets carry no ``update_time`` at all.

    Comparing the timestamps alone would be NULL for every one of their rows,
    so ``WHEN MATCHED`` would stop firing and both detail tables would freeze
    while the loads kept reporting success.
    """

    sql = _merge_sql()
    assert "source.{column_name}:update_time::NUMBER IS NULL" in sql
    assert "OR target.{column_name}:update_time::NUMBER IS NULL" in sql


# -- the message gate -------------------------------------------------------
#
# ``select_conversations_needing_messages.sql`` decides which conversations a
# messages run walks. It runs through the domain script runner rather than a
# cursor, so the stub below answers ``execute_stream`` and hands the rendered
# script back for inspection.

_MESSAGE_BACKLOG = _snowflake.MessageBacklog(
    list_table="SCHEMA.CONVERSATIONS_CX",
    list_column="conversations_cx_data",
    detail_table="SCHEMA.MESSAGES_CX",
    detail_column="messages_cx_data",
)


def _gate_ops(
    rows: list[Any], detail_table_exists: bool = True
) -> tuple[_snowflake_ops.SnowflakeOps, MagicMock]:
    """Ops whose script runner returns ``rows``, plus the connection."""

    connection = MagicMock()
    exists_row = (1 if detail_table_exists else 0,)
    connection.cursor.return_value.execute.return_value.fetchone.return_value = (
        exists_row
    )
    connection.execute_stream.return_value = [rows]
    return _snowflake_ops.SnowflakeOps(MagicMock(), connection), connection


def _gate_sql(connection: MagicMock) -> str:
    """The script exactly as the runner received it, placeholders filled."""

    return connection.execute_stream.call_args.args[0].getvalue()


def _gate_template() -> str:
    return (
        pathlib.Path(_snowflake.__file__).parent
        / "sql"
        / "select_conversations_needing_messages.sql"
    ).read_text(encoding="utf-8")


def test_the_message_gate_returns_the_conversation_ids() -> None:
    """The first column of each row is the conversation id to walk."""

    ops, _ = _gate_ops([("c1",), ("c2",)])
    assert ops.conversations_needing_messages(_MESSAGE_BACKLOG, 5000) == [
        "c1",
        "c2",
    ]


def test_the_message_gate_reads_either_row_shape() -> None:
    """A dict cursor and a tuple cursor must give the same answer.

    The script runner hands back whatever the connection's cursor class
    yields. Indexing ``row[0]`` works for tuples and raises ``KeyError`` on a
    dict, so a gate that passes locally could fail on another driver setup.
    """

    ops, _ = _gate_ops([{"CONVERSATION_ID": "c1"}, {"CONVERSATION_ID": "c2"}])
    assert ops.conversations_needing_messages(_MESSAGE_BACKLOG, 5000) == [
        "c1",
        "c2",
    ]


def test_the_message_gate_drops_empty_ids() -> None:
    """An empty id would be walked as a request for no conversation at all."""

    ops, _ = _gate_ops([("c1",), (None,), ("",), ()])
    assert ops.conversations_needing_messages(_MESSAGE_BACKLOG, 5000) == ["c1"]


def test_the_message_gate_joins_the_newest_message_against_stored_ids() -> (
    None
):
    """Stored-newest-message is the whole definition of a complete thread.

    Downloads write a thread's messages only on a clean walk, so a thread is
    either fully stored or not at all. That only holds if the join is on the
    list row's newest message id and an unmatched row is what qualifies.
    """

    ops, connection = _gate_ops([])
    ops.conversations_needing_messages(_MESSAGE_BACKLOG, 5000)
    sql = _gate_sql(connection)
    assert (
        "conversations_cx_data:latest_message:id::STRING AS latest_message_id"
        in sql
    )
    assert "messages_cx_data:id::STRING AS message_id" in sql
    assert "FROM SCHEMA.CONVERSATIONS_CX" in sql
    assert "FROM SCHEMA.MESSAGES_CX" in sql
    assert "LEFT JOIN stored AS s ON t.latest_message_id = s.message_id" in sql
    assert "OR s.message_id IS NULL" in sql


def test_a_thread_with_no_newest_message_is_still_selected() -> None:
    """Leaving such a thread out would hide it for good.

    None has been seen, but a conversation with no ``latest_message`` would
    never match a stored id and never be walked, while walking it costs one
    call that comes back empty.
    """

    ops, connection = _gate_ops([])
    ops.conversations_needing_messages(_MESSAGE_BACKLOG, 5000)
    assert "t.latest_message_id IS NULL" in _gate_sql(connection)


def test_the_message_gate_takes_the_newest_activity_first_and_caps() -> None:
    """The order decides which threads a run cut short by the cap walks.

    The freshest work goes first. Older outstanding threads are not dropped:
    they stay selected and are walked once a run has room.
    """

    ops, connection = _gate_ops([])
    ops.conversations_needing_messages(_MESSAGE_BACKLOG, 1234)
    sql = _gate_sql(connection)
    assert "ORDER BY t.latest_activity DESC NULLS LAST" in sql
    assert sql.rstrip().endswith("LIMIT 1234")


def test_an_absent_message_table_stands_in_as_an_empty_set() -> None:
    """Before the first messages load every conversation is owed a walk.

    The message table is created downstream of the download, so on the first
    run it does not exist and naming it would fail the query.
    """

    ops, connection = _gate_ops([("c1",)], detail_table_exists=False)
    ids = ops.conversations_needing_messages(_MESSAGE_BACKLOG, 5000)
    sql = _gate_sql(connection)
    assert ids == ["c1"]
    assert "SCHEMA.MESSAGES_CX" not in sql
    assert "FROM (SELECT NULL::VARIANT AS messages_cx_data WHERE 1 = 0)" in sql


def test_the_message_gate_script_is_a_single_statement() -> None:
    """The runner flattens every statement's rows into one list.

    A second statement in the file would interleave its rows with the
    conversation ids, and nothing reading the result could separate them.
    """

    body = "\n".join(
        line
        for line in _gate_template().splitlines()
        if not line.lstrip().startswith("--")
    )
    assert ";" not in body


def test_the_message_gate_script_has_only_known_placeholders() -> None:
    """The runner applies ``str.format_map``, so every brace is a placeholder.

    A literal brace -- a JSON path written with one, say -- would raise
    ``KeyError`` at run time rather than at review.
    """

    mapping = {
        "list_table": "L",
        "list_column": "lc",
        "detail_table": "D",
        "detail_column": "dc",
        "limit": "1",
    }
    rendered = _gate_template().format_map(mapping)
    assert "{" not in rendered and "}" not in rendered
