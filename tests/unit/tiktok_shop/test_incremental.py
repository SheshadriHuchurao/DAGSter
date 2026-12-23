"""Unit tests for the 202509 incremental window helpers."""

from __future__ import annotations

import datetime
from unittest.mock import MagicMock, patch

from sharkninja.tiktok_shop import _snowflake as tiktok_snowflake
from sharkninja.tiktok_shop import constants
from sharkninja.tiktok_shop.assets import _incremental

_MODULE = "sharkninja.tiktok_shop.assets._incremental"
_TODAY = datetime.date(2026, 9, 11)


def _snowflake() -> MagicMock:
    resource = MagicMock()
    resource.get_connection.return_value.__enter__.return_value = MagicMock()
    return resource


# -- resolve_list_lookback --------------------------------------------------


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_list_lookback_is_the_widest_window_on_a_first_load(
    mock_ops, _now
) -> None:
    """An absent table has no history to resume from."""

    mock_ops.return_value.table_exists.return_value = False
    mock_ops.return_value.latest_dated_row.return_value = None
    days = _incremental.resolve_list_lookback(
        MagicMock(),
        _snowflake(),
        table_name="T",
        column_name="c",
        date_key="date",
    )
    assert days == constants.PERFORMANCE_MAX_HISTORY_DAYS


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_list_lookback_is_the_widest_window_when_the_table_is_empty(
    mock_ops, _now
) -> None:
    """An empty table cannot prove the first load ever finished.

    The stage-and-table asset creates it before the load runs, so a merge
    that failed leaves the same empty table a silent shop would. Narrowing to
    the floor here would abandon the rest of the history permanently.
    """

    mock_ops.return_value.table_exists.return_value = True
    mock_ops.return_value.latest_dated_row.return_value = None
    days = _incremental.resolve_list_lookback(
        MagicMock(),
        _snowflake(),
        table_name="T",
        column_name="c",
        date_key="date",
    )
    assert days == constants.PERFORMANCE_MAX_HISTORY_DAYS


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_list_lookback_spans_the_gap_after_an_outage(mock_ops, _now) -> None:
    """A run after a nine-day outage downloads all nine days."""

    mock_ops.return_value.latest_dated_row.return_value = datetime.date(
        2026, 9, 2
    )
    days = _incremental.resolve_list_lookback(
        MagicMock(),
        _snowflake(),
        table_name="T",
        column_name="c",
        date_key="date",
    )
    assert days == 9


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_list_lookback_never_drops_below_the_restatement_floor(
    mock_ops, _now
) -> None:
    """A current table still refreshes the days TikTok restates."""

    mock_ops.return_value.latest_dated_row.return_value = _TODAY
    days = _incremental.resolve_list_lookback(
        MagicMock(),
        _snowflake(),
        table_name="T",
        column_name="c",
        date_key="date",
    )
    assert days == constants.LIST_REFRESH_DAYS


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_list_lookback_is_capped_at_the_api_floor(mock_ops, _now) -> None:
    """A very old table cannot ask for more than the API serves."""

    mock_ops.return_value.latest_dated_row.return_value = datetime.date(
        2024, 1, 1
    )
    days = _incremental.resolve_list_lookback(
        MagicMock(),
        _snowflake(),
        table_name="T",
        column_name="c",
        date_key="date",
    )
    assert days == constants.PERFORMANCE_MAX_HISTORY_DAYS


# -- resolve_active_item_ids ------------------------------------------------


def _source() -> _incremental.ItemSource:
    return _incremental.ItemSource(
        list_table="L",
        list_column="c",
        detail_table="D",
        id_key="id",
        detail_column="dc",
        detail_id_key="video_id",
    )


def _backlog(ops: MagicMock) -> tiktok_snowflake.DetailBacklog:
    return ops.items_needing_detail.call_args.args[0]


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_the_backlog_is_asked_for_per_item_staleness(mock_ops, _now) -> None:
    """Selection compares each item's own fetch against its own activity.

    A table-wide watermark cannot survive the per-run cap: the first capped
    run would move it to today and everything that did not fit would stop
    qualifying. The settling period is what stops an item being accepted on
    a fetch made before TikTok finished restating that day.
    """

    ops = mock_ops.return_value
    ops.items_needing_detail.return_value = ["a", "b"]
    ids = _incremental.resolve_active_item_ids(
        MagicMock(), _snowflake(), _source()
    )
    assert ids == ["a", "b"]
    backlog = _backlog(ops)
    assert backlog.settle_days == constants.DETAIL_ACTIVE_ITEM_DAYS
    assert backlog.backfill_since == _TODAY - datetime.timedelta(
        days=constants.VIDEO_PERFORMANCE_DETAIL_FULL_REFRESH_LOOKBACK_DAYS
    )
    assert backlog.detail_id_key == "video_id"


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_the_backfill_horizon_is_the_api_ceiling(mock_ops, _now) -> None:
    """Never-fetched items are looked for across the whole servable window.

    Anything older than this cannot be fetched from the detail endpoint
    anyway, so it would only ever return skipped days.
    """

    ops = mock_ops.return_value
    ops.items_needing_detail.return_value = []
    _incremental.resolve_active_item_ids(MagicMock(), _snowflake(), _source())
    assert _backlog(ops).backfill_since == _TODAY - datetime.timedelta(
        days=constants.VIDEO_PERFORMANCE_DETAIL_FULL_REFRESH_LOOKBACK_DAYS
    )


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_a_new_detail_table_backfills_without_a_wide_window(
    mock_ops, _now
) -> None:
    """An empty detail table is seeded by comparison, not by a wide window.

    Measured 2026-09-11 on us_ninja_kitchen: 52,848 items genuinely owed
    work against a 147,195 catalogue, because most already had detail rows.
    Asking by window alone cannot tell those apart.
    """

    ops = mock_ops.return_value
    ops.items_needing_detail.return_value = ["a"]
    _incremental.resolve_active_item_ids(MagicMock(), _snowflake(), _source())
    backlog = _backlog(ops)
    assert backlog.detail_table == "D"
    assert backlog.list_table == "L"


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_a_run_is_capped_so_the_first_seed_is_survivable(
    mock_ops, _now
) -> None:
    """The per-run budget is what bounds a large backlog.

    Measured 2026-09-11: us_ninja_kitchen owed 52,848 items after a run gap,
    against a shared quota that already fails on the full catalogue.
    """

    ops = mock_ops.return_value
    ops.items_needing_detail.return_value = []
    _incremental.resolve_active_item_ids(MagicMock(), _snowflake(), _source())
    assert (
        ops.items_needing_detail.call_args.args[1]
        == constants.DETAIL_MAX_ITEMS_PER_RUN
    )


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_active_items_are_none_before_the_list_ever_ran(
    mock_ops, _now
) -> None:
    """No list history at all is the caller's signal to ask the API."""

    ops = mock_ops.return_value
    ops.table_exists.return_value = False
    assert (
        _incremental.resolve_active_item_ids(
            MagicMock(), _snowflake(), _source()
        )
        is None
    )
    ops.items_needing_detail.assert_not_called()


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_an_empty_list_table_is_not_a_first_load(mock_ops, _now) -> None:
    """A list table that exists but holds nothing still means "ran, quiet".

    Only the list pipeline creates that table, so its presence proves the
    pipeline completed. Treating empty as "never ran" would send a new or
    permanently silent shop through the full catalogue walk every night.
    """

    ops = mock_ops.return_value
    ops.table_exists.return_value = True
    ops.items_needing_detail.return_value = []
    assert (
        _incremental.resolve_active_item_ids(
            MagicMock(), _snowflake(), _source()
        )
        == []
    )


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_a_capped_run_is_reported(mock_ops, _now) -> None:
    """A truncated run says so, because the backlog is then not yet drained."""

    context = MagicMock()
    ops = mock_ops.return_value
    ops.table_exists.return_value = True
    ops.items_needing_detail.return_value = [
        str(n) for n in range(constants.DETAIL_MAX_ITEMS_PER_RUN)
    ]
    _incremental.resolve_active_item_ids(context, _snowflake(), _source())
    assert any(
        "Capped at" in call.args[0] for call in context.log.info.call_args_list
    )


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_a_quiet_shop_is_empty_rather_than_unknown(mock_ops, _now) -> None:
    """A populated list with no recent activity yields no work, not a walk.

    Returning the first-load sentinel here would send a shop that simply had
    a quiet week through the whole-catalogue path, which is the request
    volume the incremental window exists to avoid.
    """

    ops = mock_ops.return_value
    ops.table_exists.return_value = True
    ops.items_needing_detail.return_value = []
    assert (
        _incremental.resolve_active_item_ids(
            MagicMock(), _snowflake(), _source()
        )
        == []
    )


# -- the tier gate's reporting ----------------------------------------------
#
# A gated run that selects nothing still materialises green: the download
# writes an empty file, the S3 mirror is rewritten with it, and the merge is
# a no-op. Nothing fails, so the log line is the only signal that a gate has
# stopped admitting work -- which is what these pin.


def _gated_source() -> _incremental.ItemSource:
    return _incremental.ItemSource(
        list_table="L",
        list_column="c",
        detail_table="D",
        id_key="id",
        detail_column="dc",
        detail_id_key="video_id",
        tier=tiktok_snowflake.TierGate(
            views_key="views",
            gmv_key="gmv:amount",
            min_views=100,
            window_days=2,
        ),
    )


def _messages(recorder: MagicMock) -> list[str]:
    """The format strings passed to one log level."""

    return [call.args[0] for call in recorder.call_args_list]


def _gated_ops(
    mock_ops: MagicMock,
    item_ids: list[str],
    anchor: "datetime.date | None",
    unfiltered: "int | None" = 10,
) -> MagicMock:
    """A stubbed ops that has already answered a gated backlog query."""

    ops = mock_ops.return_value
    ops.table_exists.return_value = True
    ops.items_needing_detail.return_value = item_ids
    ops.tier_anchor = anchor
    ops.tier_unfiltered = unfiltered
    return ops


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_the_gate_reaches_the_backlog_query(mock_ops, _now) -> None:
    """The gate is worthless if it is dropped on the way to the query."""

    ops = _gated_ops(mock_ops, ["a"], _TODAY)
    source = _gated_source()
    _incremental.resolve_active_item_ids(MagicMock(), _snowflake(), source)
    assert _backlog(ops).tier == source.tier


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_a_gated_run_that_selects_nothing_warns(mock_ops, _now) -> None:
    """Zero selected under a gate is a WARNING, never an info line.

    Nothing about the run fails, so an info line would sit unread among the
    41 other storefronts' logs. A gate that has stopped admitting work and a
    genuinely quiet shop look identical from the row count alone.
    """

    context = MagicMock()
    _gated_ops(mock_ops, [], datetime.date(2026, 9, 10))
    assert (
        _incremental.resolve_active_item_ids(
            context, _snowflake(), _gated_source()
        )
        == []
    )
    warnings = _messages(context.log.warning)
    assert any("cleared the tier gate" in message for message in warnings)
    assert not any(
        "cleared the tier gate" in message
        for message in _messages(context.log.info)
    )


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_a_gated_run_with_no_dated_rows_warns(mock_ops, _now) -> None:
    """No anchor at all is a different fault and says so separately.

    There was no window to score, rather than a window nothing cleared.
    """

    context = MagicMock()
    _gated_ops(mock_ops, [], None, unfiltered=None)
    _incremental.resolve_active_item_ids(
        context, _snowflake(), _gated_source()
    )
    assert any(
        "no dated rows at all" in message
        for message in _messages(context.log.warning)
    )


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_a_stale_anchor_warns_even_when_items_were_selected(
    mock_ops, _now
) -> None:
    """A gate scoring stale days still fills a run, so the count hides it.

    The window is anchored on the list table's newest day, so a list
    pipeline that stopped delivering leaves the gate scoring the same frozen
    days every night and selecting a plausible-looking number of items.
    """

    context = MagicMock()
    _gated_ops(
        mock_ops,
        ["a"],
        _TODAY
        - datetime.timedelta(days=constants.DETAIL_ACTIVE_ITEM_DAYS + 1),
    )
    _incremental.resolve_active_item_ids(
        context, _snowflake(), _gated_source()
    )
    assert any(
        "days behind" in message for message in _messages(context.log.warning)
    )


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_a_lag_within_the_settling_window_is_not_warned_about(
    mock_ops, _now
) -> None:
    """TikTok settles a day or two late, so ordinary lag is not a fault.

    Pins the boundary: warning above ``DETAIL_ACTIVE_ITEM_DAYS``, silence at
    it. A tighter threshold would warn on every healthy run of every shop.
    """

    context = MagicMock()
    _gated_ops(
        mock_ops,
        ["a"],
        _TODAY - datetime.timedelta(days=constants.DETAIL_ACTIVE_ITEM_DAYS),
    )
    _incremental.resolve_active_item_ids(
        context, _snowflake(), _gated_source()
    )
    context.log.warning.assert_not_called()


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_an_ungated_empty_run_is_not_warned_about(mock_ops, _now) -> None:
    """An ungated empty run defers work; a gated one excludes it.

    ``sku_performance_detail`` passes no tier, and an empty backlog there
    means every SKU is already current -- the normal state, not a signal.
    """

    context = MagicMock()
    ops = mock_ops.return_value
    ops.table_exists.return_value = True
    ops.items_needing_detail.return_value = []
    ops.tier_unfiltered = None
    ops.tier_anchor = None
    _incremental.resolve_active_item_ids(context, _snowflake(), _source())
    context.log.warning.assert_not_called()


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_the_tier_gate_reports_what_it_excluded(mock_ops, _now) -> None:
    """The before/after counts are how the gate's cost saving is read.

    Logged lazily, so the arguments rather than a rendered string are what
    can be pinned -- and they are the part that would go wrong.
    """

    context = MagicMock()
    _gated_ops(mock_ops, ["a", "b"], _TODAY, unfiltered=10)
    _incremental.resolve_active_item_ids(
        context, _snowflake(), _gated_source()
    )
    line = next(
        call
        for call in context.log.info.call_args_list
        if call.args[0].startswith("Tier gate: ")
    )
    assert line.args[1:] == (10, 2, 8, 80.0)


@patch(f"{_MODULE}._today", return_value=_TODAY)
@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_an_ungated_run_reports_no_tier_gate_line(mock_ops, _now) -> None:
    """A pipeline with no gate must not claim one narrowed its backlog."""

    context = MagicMock()
    ops = mock_ops.return_value
    ops.table_exists.return_value = True
    ops.items_needing_detail.return_value = ["a"]
    ops.tier_unfiltered = None
    _incremental.resolve_active_item_ids(context, _snowflake(), _source())
    assert not any(
        message.startswith("Tier gate: ")
        for message in _messages(context.log.info)
    )


# -- resolve_conversations_needing_messages ---------------------------------
#
# The messages pipeline has no catalogue endpoint to fall back on, so unlike
# the video and SKU gates it answers with a plain list: the conversation list
# table is the only place a conversation id can come from.


def _message_backlog() -> tiktok_snowflake.MessageBacklog:
    return tiktok_snowflake.MessageBacklog(
        list_table="S.CONVERSATIONS_CX",
        list_column="conversations_cx_data",
        detail_table="S.MESSAGES_CX",
        detail_column="messages_cx_data",
    )


@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_the_message_gate_passes_the_tables_and_columns_through(
    mock_ops: MagicMock,
) -> None:
    """The gate joins two tables on two columns; a swap selects nonsense.

    Handing the message table in as the list would ask which messages name a
    newest message that is not stored -- a question with no meaningful
    answer that still returns rows, so nothing would fail.
    """

    ops = mock_ops.return_value
    ops.table_exists.return_value = True
    ops.conversations_needing_messages.return_value = ["c1", "c2"]
    ops.row_count.return_value = 10

    ids = _incremental.resolve_conversations_needing_messages(
        MagicMock(), _snowflake(), _message_backlog()
    )

    assert ids == ["c1", "c2"]
    backlog, limit = ops.conversations_needing_messages.call_args.args
    assert backlog == _message_backlog()
    assert limit == constants.MESSAGE_THREADS_MAX_PER_RUN
    ops.table_exists.assert_called_once_with("S.CONVERSATIONS_CX")


@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_an_absent_conversation_list_yields_no_threads(
    mock_ops: MagicMock,
) -> None:
    """Before the first list load there is nothing to walk, and no fallback.

    Returning ``None`` here would invite a caller to go looking for ids
    elsewhere, and there is nowhere else: the list endpoint is the only
    source of conversation ids. The gate itself must not run, since its
    query reads a table that does not exist.
    """

    ops = mock_ops.return_value
    ops.table_exists.return_value = False
    context = MagicMock()

    ids = _incremental.resolve_conversations_needing_messages(
        context, _snowflake(), _message_backlog()
    )

    assert ids == []
    ops.conversations_needing_messages.assert_not_called()
    assert any(
        "No conversation list" in message
        for message in _messages(context.log.info)
    )


@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_a_shop_with_nothing_outstanding_is_reported_not_warned(
    mock_ops: MagicMock,
) -> None:
    """Zero outstanding is the normal state straight after a complete run.

    The messages job only runs because its own shop's conversation list has
    just loaded, so an empty answer cannot mean a stalled list pipeline the
    way it can for the video gate. Warning on it would fire on every quiet
    storefront every night and teach everyone to ignore the warning.
    """

    ops = mock_ops.return_value
    ops.table_exists.return_value = True
    ops.conversations_needing_messages.return_value = []
    ops.row_count.return_value = 3
    context = MagicMock()

    ids = _incremental.resolve_conversations_needing_messages(
        context, _snowflake(), _message_backlog()
    )

    assert ids == []
    context.log.warning.assert_not_called()
    assert context.log.info.call_args_list[-1].args[1:] == (0, 3)


@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_a_capped_message_run_reports_that_work_remains(
    mock_ops: MagicMock,
) -> None:
    """A run that hits the cap leaves the rest outstanding, and says so."""

    cap = constants.MESSAGE_THREADS_MAX_PER_RUN
    ops = mock_ops.return_value
    ops.table_exists.return_value = True
    ops.conversations_needing_messages.return_value = [
        str(i) for i in range(cap)
    ]
    ops.row_count.return_value = cap + 1
    context = MagicMock()

    _incremental.resolve_conversations_needing_messages(
        context, _snowflake(), _message_backlog()
    )

    assert any(
        message.startswith("Capped at")
        for message in _messages(context.log.info)
    )


def test_the_message_cap_sits_above_a_full_conversation_list() -> None:
    """A first load selects the whole list, so the cap must not truncate it.

    The conversation list serves at most 1,000 rows. A cap at or below that
    would cut every capped storefront's first load short and spread its seed
    over several nights for no saving.
    """

    assert (
        constants.MESSAGE_THREADS_MAX_PER_RUN
        > constants.CONVERSATION_LIST_ROW_CAP
    )


@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_the_conversation_watermark_is_the_newest_message_time(
    mock_ops: MagicMock,
) -> None:
    """The gap warning compares against when stored conversations last moved.

    That is the embedded newest message's send time; conversations carry no
    ``update_time`` of their own to use instead.
    """

    ops = mock_ops.return_value
    ops.latest_epoch_second.return_value = 1790061733

    newest = _incremental.newest_conversation_activity(
        MagicMock(),
        _snowflake(),
        table_name="S.CONVERSATIONS_CX",
        column_name="conversations_cx_data",
    )

    assert newest == 1790061733
    ops.latest_epoch_second.assert_called_once_with(
        "S.CONVERSATIONS_CX",
        column_name="conversations_cx_data",
        time_key="latest_message.create_time",
    )


@patch(f"{_MODULE}._snowflake_ops.SnowflakeOps")
def test_a_first_conversation_load_has_no_watermark(
    mock_ops: MagicMock,
) -> None:
    """No stored conversation activity means no gap can be proven yet."""

    mock_ops.return_value.latest_epoch_second.return_value = None
    context = MagicMock()

    newest = _incremental.newest_conversation_activity(
        context,
        _snowflake(),
        table_name="S.CONVERSATIONS_CX",
        column_name="conversations_cx_data",
    )

    assert newest is None
    assert any(
        "No conversation activity stored" in message
        for message in _messages(context.log.info)
    )
