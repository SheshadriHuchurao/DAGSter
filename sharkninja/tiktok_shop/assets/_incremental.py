"""Window sizing for the 202509 video and SKU pipelines, and the message gate.

Both windows are derived from what Snowflake already holds rather than fixed
at the API maximum, because refreshing everything every run exhausts the shared
rate limit: a list pipeline downloads the days missing from its table, and a
detail pipeline refreshes the items whose own detail row has fallen behind
their latest list activity, plus every item never fetched. The floors under
both exist because TikTok restates recent days as attribution settles.

The customer-service messages pipeline is gated the same way in spirit -- it
walks only the conversations its own table shows it still owes -- but on a
different question: messages are never restated, so there is no settling
period, only whether a conversation's newest message is stored yet.
"""

from __future__ import annotations

import datetime
from typing import NamedTuple, Optional

import dagster_snowflake

import dagster

from .. import _snowflake
from .. import constants as tiktok_constants
from . import _snowflake_ops


class ItemSource(NamedTuple):
    """Where a detail pipeline finds the items worth refreshing."""

    list_table: str
    list_column: str
    detail_table: str
    id_key: str
    detail_column: str
    detail_id_key: str
    date_key: str = "date"
    # Narrows the backlog to items worth a nightly call; see
    # :class:`~sharkninja.tiktok_shop._snowflake.TierGate`. ``None`` keeps a
    # pipeline on the unfiltered backlog.
    tier: Optional[_snowflake.TierGate] = None


def resolve_list_lookback(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    *,
    table_name: str,
    column_name: str,
    date_key: str,
) -> int:
    """The number of days a list run should download, ending with yesterday.

    Spans from the newest day already stored to yesterday, so a run after an
    outage widens itself and leaves no gap behind, and never drops below the
    restatement floor.

    A table holding no dated rows takes the widest window the API serves, as an
    absent one does. The stage-and-table asset creates the table before the
    load, so an empty table cannot be told apart from a first load whose merge
    failed -- narrowing on that guess would strand the untouched days for good.
    """

    maximum = tiktok_constants.PERFORMANCE_MAX_HISTORY_DAYS
    with snowflake.get_connection() as conn:
        ops = _snowflake_ops.SnowflakeOps(context, conn)
        latest = (
            ops.latest_dated_row(
                table_name, column_name=column_name, date_key=date_key
            )
            if ops.table_exists(table_name)
            else None
        )
    if latest is None:
        context.log.info("No stored history; downloading %s days", maximum)
        return maximum

    gap = (_today() - latest).days
    lookback = min(maximum, max(tiktok_constants.LIST_REFRESH_DAYS, gap))
    context.log.info(
        "Newest stored day is %s; downloading %s days",
        latest.isoformat(),
        lookback,
    )
    return lookback


def resolve_active_item_ids(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    source: ItemSource,
) -> Optional[list[str]]:
    """The items a detail run should refresh.

    ``None`` means there is no list table to narrow against, so the caller must
    discover ids from the API. An empty list means the table was read and
    reports nothing active (or, under a tier gate, nothing that cleared it) --
    a quiet shop, not a missing source. Both empty cases warn, naming the
    anchor day, because a silent zero is also how a stalled list pipeline looks.

    The table's existence is the signal, not its row count: only the list
    pipeline creates it, so a merely silent shop keeps the narrow path rather
    than walking its catalogue every night. Treating a table left behind by a
    failed first load as history is the safe direction to be wrong in.

    The result is capped at
    :data:`~sharkninja.tiktok_shop.constants.DETAIL_MAX_ITEMS_PER_RUN`; the
    remainder still compares as stale next run.
    """

    with snowflake.get_connection() as conn:
        ops = _snowflake_ops.SnowflakeOps(context, conn)
        if not ops.table_exists(source.list_table):
            context.log.info(
                "No list history for %s; ids must come from the API",
                source.list_table,
            )
            return None
        item_ids = ops.items_needing_detail(
            _snowflake.DetailBacklog(
                list_table=source.list_table,
                detail_table=source.detail_table,
                keys=_snowflake.ActivityKeys(
                    column_name=source.list_column,
                    id_key=source.id_key,
                    date_key=source.date_key,
                ),
                detail_column=source.detail_column,
                detail_id_key=source.detail_id_key,
                backfill_since=_today()
                - datetime.timedelta(
                    days=tiktok_constants.DETAIL_BACKLOG_HORIZON_DAYS
                ),
                settle_days=tiktok_constants.DETAIL_ACTIVE_ITEM_DAYS,
                tier=source.tier,
            ),
            tiktok_constants.DETAIL_MAX_ITEMS_PER_RUN,
        )
        unfiltered = ops.tier_unfiltered
        anchor = ops.tier_anchor
    if source.tier is not None:
        _warn_if_gate_starved(context, source, item_ids, anchor)
    if len(item_ids) == tiktok_constants.DETAIL_MAX_ITEMS_PER_RUN:
        context.log.info(
            "Capped at %s items this run; the rest remain outstanding and "
            "are collected next run",
            len(item_ids),
        )
    if unfiltered is not None:
        excluded = unfiltered - len(item_ids)
        share = (100.0 * excluded / unfiltered) if unfiltered else 0.0
        context.log.info(
            "Tier gate: %s items needed detail before the gate, %s after "
            "(%s excluded, %.1f%%)",
            unfiltered,
            len(item_ids),
            excluded,
            share,
        )
    context.log.info("%s items need detail", len(item_ids))
    return item_ids


def resolve_conversations_needing_messages(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    backlog: _snowflake.MessageBacklog,
) -> list[str]:
    """The conversations a messages run should walk, newest activity first.

    A conversation qualifies when the message its list row names as the
    newest is not stored, which covers a conversation never walked, one that
    has moved since, and one whose last walk failed part-way. Nothing
    qualifying is an ordinary answer -- a quiet shop, or a run straight after
    a complete one -- and the run that follows walks nothing.

    Returns a list, never ``None``, unlike :func:`resolve_active_item_ids`.
    The video and SKU pipelines can fall back to a catalogue endpoint when
    their list table is missing; conversations have no such endpoint, so with
    no list table there is nothing to discover from and nothing lost by
    waiting for the list load that creates it.

    The result is capped at
    :data:`~sharkninja.tiktok_shop.constants.MESSAGE_THREADS_MAX_PER_RUN`;
    the remainder still qualifies next run.
    """

    limit = tiktok_constants.MESSAGE_THREADS_MAX_PER_RUN
    with snowflake.get_connection() as conn:
        ops = _snowflake_ops.SnowflakeOps(context, conn)
        if not ops.table_exists(backlog.list_table):
            context.log.info(
                "No conversation list in %s yet; no messages to walk until "
                "it loads",
                backlog.list_table,
            )
            return []
        conversation_ids = ops.conversations_needing_messages(backlog, limit)
        stored = ops.row_count(backlog.list_table)
    context.log.info(
        "%s of %s stored conversations need a message walk",
        len(conversation_ids),
        stored,
    )
    if len(conversation_ids) == limit:
        context.log.info(
            "Capped at %s conversations this run; the rest remain "
            "outstanding and are walked next run",
            limit,
        )
    return conversation_ids


def newest_conversation_activity(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    *,
    table_name: str,
    column_name: str,
) -> Optional[int]:
    """When the newest stored conversation last moved, in epoch seconds.

    Read before a conversation walk so the walk can tell a capped list that
    overlaps the last one from a capped list that skipped past
    conversations no later walk can reach. ``None`` on a first load, which
    has nothing to compare against.
    """

    with snowflake.get_connection() as conn:
        newest = _snowflake_ops.SnowflakeOps(
            context, conn
        ).latest_epoch_second(
            table_name,
            column_name=column_name,
            time_key="latest_message.create_time",
        )
    if newest is None:
        context.log.info(
            "No conversation activity stored in %s yet", table_name
        )
    else:
        context.log.info(
            "Newest stored conversation activity in %s is %s",
            table_name,
            newest,
        )
    return newest


def _warn_if_gate_starved(
    context: dagster.AssetExecutionContext,
    source: ItemSource,
    item_ids: list[str],
    anchor: Optional[datetime.date],
) -> None:
    """Warn when a gated run finds nothing, and say why.

    Selecting nothing still materialises successfully -- the merge is a no-op
    that leaves stored rows intact -- so no check fires. That is right for a
    quiet shop and wrong to be silent about for one whose list pipeline has
    stopped delivering, and the row count alone cannot tell them apart. The
    list table's newest day can.
    """

    if item_ids:
        if anchor is not None:
            lag = (_today() - anchor).days
            if lag > tiktok_constants.DETAIL_ACTIVE_ITEM_DAYS:
                context.log.warning(
                    "%s holds nothing newer than %s (%s days behind); the "
                    "tier gate is scoring stale activity",
                    source.list_table,
                    anchor.isoformat(),
                    lag,
                )
        return
    if anchor is None:
        context.log.warning(
            "No items need detail: %s holds no dated rows at all, so there "
            "is no activity window to score",
            source.list_table,
        )
        return
    context.log.warning(
        "No items need detail: nothing in %s cleared the tier gate over the "
        "%s day(s) ending %s. A quiet shop looks the same as a list pipeline "
        "that has stopped delivering -- check that day against today",
        source.list_table,
        source.tier.window_days if source.tier else 0,
        anchor.isoformat(),
    )


def _today() -> datetime.date:
    return datetime.datetime.now(datetime.timezone.utc).date()
