"""Download helpers for the TikTok Shop customer-service conversations.

Two endpoints, in a list-then-detail pair:

* ``/customer_service/202309/conversations`` lists a shop's conversations,
  each carrying its newest message. It is **row-capped, not dated**: it
  serves at most ``CONVERSATION_LIST_ROW_CAP`` rows however many the shop
  holds, takes no date parameter, and ignores ``sort_order``, so nothing
  reaches past the cap. A busy shop's cap covers less than a day, which is
  why those shops walk it more than once a day and why the walk warns when
  conversations may have fallen past the cap.
* ``/customer_service/202309/conversations/{id}/messages`` pages through one
  conversation's messages.

Endpoint behaviours this module is shaped by:

* **An empty page mid-walk is ordinary.** The list returns a page with no
  rows and a token pointing further on every capped shop, so a walk ends only
  on an empty ``next_page_token``, never on an empty page. The shared
  pagination walk already works that way.
* **The list repeats a conversation across pages** when it moves mid-walk,
  and carries no ``update_time`` for the merge to order the copies by. The
  download keeps the copy with the newest message, so the merge receives one
  row per conversation and never a stale one.
* **A conversation changes, and nothing in it says when.** The download
  stamps ``update_time`` with its newest message's send time in
  microseconds, unless the payload already carries one. The shared merge
  orders snapshots by ``update_time``, so a slower run holding an older
  snapshot cannot overwrite a newer one and leave the gate comparing against
  a replaced message.
* **A message carries no conversation id.** It is stamped on at download;
  without it the messages table has no way back to its conversation.
* **A conversation the endpoint cannot serve answers HTTP 500** (code
  36009003) rather than a not-found code. It is retried like any 5xx, then
  counted as failed and selected again next run.
* **A code in ``MESSAGE_SKIPPABLE_CODES`` rejects one conversation**, which
  is skipped the same way.

The messages walk is **atomic per conversation**: a conversation's messages
are kept only when its walk reaches the last page. A walk that fails part-way
keeps nothing, so its newest message stays unstored and the gate in
:func:`._incremental.resolve_conversations_needing_messages` selects it again.
That is what lets the gate treat a stored newest message as a complete
conversation, and why there is no page cap: a capped walk would end cleanly
while incomplete, and nothing could tell it apart from a finished one.
"""

from __future__ import annotations

import dataclasses
import json
import pathlib
from typing import Any, Optional

import dagster

from .. import constants as tiktok_constants
from . import utils
from ._detail_common import (
    _THROTTLED_BURST,
    _failure_budget,
    _mark_throttled_burst,
)
from .utils import (
    _derive_page_sizes,
    _fetch_page,
    _handle_page_fetch_error,
    _parse_page,
)

_CONVERSATIONS_URI = (
    "https://open-api.tiktokglobalshop.com"
    "/customer_service/202309/conversations"
)

_LIST_FILE_PREFIX = "conversations"
_LIST_FILE = "conversations.json"
_MESSAGES_FILE = "messages.json"

# The field stamped onto every message, naming the conversation it belongs
# to. The payload does not carry it.
_CONVERSATION_ID_FIELD = "conversation_id"

# Set on an error raised out of a conversation walk: the pages that walk had
# fetched, so the log says whether the first page or a later one failed.
_PAGES_BEFORE_FAILURE = "conversation_pages_before_failure"

# The field the shared merge orders snapshots of one row by
# (``sql/merge_into_table.sql``). A conversation carries none of its own, so
# it is stamped with :func:`_recency`, in microseconds: whole seconds would
# let two snapshots naming messages sent in the same second compare equal.
_ORDERING_FIELD = "update_time"

# How often a messages run reports progress. A first load walks a thousand
# conversations over most of an hour, and a silent run looks the same as a
# hung one.
_PROGRESS_EVERY = 100


def download_conversations(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    *,
    local_dir: str,
    previous_newest_activity: Optional[int],
) -> pathlib.Path:
    """The directory holding one JSON array of the shop's conversations.

    The whole list is walked every run; it is capped, so the walk costs the
    same however much history the table holds. One row per conversation: a
    conversation the list served twice keeps its copy with the newest
    message. A shop with no conversations writes an empty array, which loads
    nothing and is correct rather than a fault.

    ``previous_newest_activity`` is the newest message time already stored,
    in epoch seconds, or ``None`` on a first load. It is what lets the walk
    tell a capped list that overlaps the last one from a capped list that
    skipped past conversations no later walk can reach.
    """

    output_dir = pathlib.Path(local_dir)
    utils.clear_json_files(output_dir)
    params = utils.DownloadParams(
        uri=_CONVERSATIONS_URI,
        item_field="conversations",
        file_prefix=_LIST_FILE_PREFIX,
        extra_query={
            "shop_cipher": auth.shop_cipher,
            "page_size": str(tiktok_constants.CONVERSATION_PAGE_SIZE),
        },
    )
    utils.download_paginated_data(
        context, auth=auth, params=params, output_dir=output_dir
    )

    page_files = sorted(output_dir.glob(f"{_LIST_FILE_PREFIX}_page_*.json"))
    served: list[dict] = []
    for page_file in page_files:
        with open(page_file, "r", encoding="utf-8") as fh:
            served.extend(json.load(fh))
        page_file.unlink()
    conversations, without_id = _newest_copy_per_conversation(served)
    for row in conversations:
        recency = _recency(row)
        if recency is not None:
            row.setdefault(_ORDERING_FIELD, recency)
    with open(output_dir / _LIST_FILE, "w", encoding="utf-8") as fh:
        json.dump(conversations, fh, indent=2)

    context.log.info(
        "Conversation list walk: %s pages, %s rows, %s unique "
        "conversations, %s duplicates across pages; saved %s",
        len(page_files),
        len(served),
        len(conversations),
        len(served) - len(conversations) - without_id,
        _LIST_FILE,
    )
    if without_id:
        # A row with no id cannot be merged on its key, and inserting it
        # unkeyed would add another copy on every run.
        context.log.warning(
            "Dropped %s conversation rows that carried no id",
            without_id,
        )
    # Every row served, older duplicates included: a moved conversation's
    # older copy still shows how far back the walk reached.
    activity = [
        time
        for time in (_newest_activity(row) for row in served)
        if time is not None
    ]
    # Only a fully dated cap proves it was filled by activity since the last
    # walk: an undated row could be the oldest one served.
    _warn_if_rows_fell_past_the_cap(
        context,
        rows_served=len(served),
        oldest_activity=(
            min(activity)
            if activity and len(activity) == len(served)
            else None
        ),
        previous_newest_activity=previous_newest_activity,
    )
    context.add_output_metadata(
        {
            "pages": len(page_files),
            "rows_served": len(served),
            "conversations": len(conversations),
            "oldest_activity": min(activity) if activity else None,
            "newest_activity": max(activity) if activity else None,
        }
    )
    return output_dir


def download_conversation_messages(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    conversation_ids: list[str],
    *,
    local_dir: str,
) -> pathlib.Path:
    """The directory holding one JSON array of the conversations' messages.

    Every message is stamped with the conversation it belongs to. Only
    conversations walked to their last page contribute; see the module
    docstring for why that is the whole correctness argument.

    A conversation that still fails once its retries are spent is left
    behind and selected again next run, because the load merges and losing
    one conversation costs freshness rather than data. The run stops early
    once more fail than the detail runs' failure budget allows, which is
    what a quota wall looks like. A non-retryable error, such as a rejected
    token or signature, is raised at once, as the other detail runs do: it
    is not about one conversation, and tolerating it would let a quiet shop
    report an empty success.

    A code in ``MESSAGE_SKIPPABLE_CODES`` rejects one conversation, so that
    conversation is skipped like one that failed its retries.

    The run fails only when it walked nothing and either failed past that
    budget or stopped on a throttling streak: a quota spent from the start
    is not an empty success. Failing on every walk-less run instead would turn one conversation the
    endpoint cannot serve into a red run every night on a quiet shop, where
    it may be the only conversation outstanding.
    """

    output_dir = pathlib.Path(local_dir)
    output_dir.mkdir(exist_ok=True)
    utils.clear_json_files(output_dir)

    run = _MessageRun(requested=len(conversation_ids))
    if conversation_ids:
        context.log.info(
            "Walking messages for %s conversations", run.requested
        )
    for conversation_id in conversation_ids:
        try:
            messages, pages = _walk_conversation(
                context, auth, conversation_id
            )
        except utils.TikTokAPIError as exc:
            if (
                not exc.retryable
                and exc.code not in tiktok_constants.MESSAGE_SKIPPABLE_CODES
            ):
                raise
            if run.abandon(context, conversation_id, exc):
                break
            continue
        # Only a walk that reached its last page gets here, which is what
        # keeps a part-walked conversation out of the table entirely.
        run.keep(context, conversation_id, messages, pages)

    quota_spent = (
        run.throttled_streak
        >= tiktok_constants.DETAIL_MAX_CONSECUTIVE_THROTTLES
    )
    if not run.walked and (len(run.failed) > run.budget or quota_spent):
        raise RuntimeError(
            f"Not one of the {run.requested} conversations selected could be "
            f"walked: {len(run.failed)} failed after retries "
            f"({run.throttled_streak} throttled in a row; this run tolerates "
            f"{run.budget} failures). That is the API, its quota or the "
            "credentials rather than any one conversation, so the run fails "
            "instead of reporting an empty success."
        )

    with open(output_dir / _MESSAGES_FILE, "w", encoding="utf-8") as fh:
        json.dump(run.records, fh, indent=2)
    context.log.info(
        "Saved %s with %s messages across %s conversations (%s failed, %s "
        "not attempted); at most %s pages in one conversation",
        _MESSAGES_FILE,
        len(run.records),
        run.walked,
        len(run.failed),
        run.requested - run.walked - len(run.failed),
        run.deepest,
    )
    context.add_output_metadata(
        {
            "conversations_requested": run.requested,
            "conversations_walked": run.walked,
            "conversations_failed": len(run.failed),
            "messages": len(run.records),
            "max_pages_in_one_conversation": run.deepest,
        }
    )
    return output_dir


@dataclasses.dataclass
class _MessageRun:
    """What one messages run has kept and lost so far."""

    requested: int
    records: list[dict] = dataclasses.field(default_factory=list)
    failed: list[str] = dataclasses.field(default_factory=list)
    walked: int = 0
    deepest: int = 0
    # Conversations abandoned to throttling in a row. The failure budget
    # alone cannot catch a spent quota on a large run: each throttled
    # conversation spends its whole retry budget before it counts.
    throttled_streak: int = 0

    @property
    def budget(self) -> int:
        """Failures this run tolerates before it treats the API as broken."""

        return _failure_budget(self.requested)

    def keep(
        self,
        context: dagster.AssetExecutionContext,
        conversation_id: str,
        messages: list[dict],
        pages: int,
    ) -> None:
        """The tally after one conversation is walked to its last page."""

        self.walked += 1
        self.throttled_streak = 0
        self.deepest = max(self.deepest, pages)
        if not messages:
            context.log.warning(
                "Conversation %s returned no messages at all", conversation_id
            )
        self.records.extend(messages)
        if self.walked % _PROGRESS_EVERY == 0:
            context.log.info(
                "Messages: %s of %s conversations walked, %s messages so far",
                self.walked,
                self.requested,
                len(self.records),
            )

    def abandon(
        self,
        context: dagster.AssetExecutionContext,
        conversation_id: str,
        exc: utils.TikTokAPIError,
    ) -> bool:
        """Whether the run should stop, once this conversation is given up."""

        context.log.warning(
            "Conversation %s abandoned after %s pages (status=%s, code=%s, "
            "request_id=%s). Nothing was kept for it, so it is selected again "
            "next run.",
            conversation_id,
            getattr(exc, _PAGES_BEFORE_FAILURE, None),
            exc.status_code,
            exc.code,
            exc.payload.get("request_id"),
        )
        self.failed.append(conversation_id)
        # The burst marker counts too: a throttling burst often ends on a
        # 5xx, which would otherwise reset the streak every time.
        throttled = utils.is_rate_limited(exc) or getattr(
            exc, _THROTTLED_BURST, False
        )
        self.throttled_streak = self.throttled_streak + 1 if throttled else 0
        streak = tiktok_constants.DETAIL_MAX_CONSECUTIVE_THROTTLES
        if self.throttled_streak >= streak:
            context.log.warning(
                "Stopping early: %s conversations in a row were throttled, so "
                "the shared quota is spent. Keeping the %s messages already "
                "walked; the rest stay outstanding for the next run.",
                self.throttled_streak,
                len(self.records),
            )
            return True
        if len(self.failed) <= self.budget:
            return False
        context.log.warning(
            "Stopping early: %s of %s conversations failed, past the %s this "
            "run tolerates. Keeping the %s messages already walked; the rest "
            "stay outstanding for the next run.",
            len(self.failed),
            self.requested,
            self.budget,
            len(self.records),
        )
        return True


def _walk_conversation(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    conversation_id: str,
) -> tuple[list[dict], int]:
    """Every message of one conversation, and how many pages it took.

    Raises rather than returning what it has when a page fails past its
    retries: the messages gathered so far are discarded with the exception,
    which is the atomicity the gate relies on.

    No ``sort_order`` is sent. Order does not matter to an all-or-nothing
    walk, and asking for one would invite reading page one as special.
    """

    params = utils.DownloadParams(
        uri=f"{_CONVERSATIONS_URI}/{conversation_id}/messages",
        item_field="messages",
        file_prefix="messages",
        extra_query={
            "shop_cipher": auth.shop_cipher,
            "page_size": str(tiktok_constants.MESSAGE_PAGE_SIZE),
        },
    )
    page_sizes = _derive_page_sizes(params)
    size_index = 0
    failures = 0
    page_token: Optional[str] = None
    pages = 0
    messages: list[dict] = []
    # Throttling anywhere in this walk marks its failure as throttled.
    throttled = False
    while True:
        try:
            data = _fetch_page(
                auth, params, page_token, page_sizes[size_index]
            )
        except utils.TikTokAPIError as exc:
            throttled = throttled or utils.is_rate_limited(exc)
            try:
                failures, size_index = _handle_page_fetch_error(
                    context, exc, failures, size_index, page_sizes
                )
            except utils.TikTokAPIError:
                setattr(exc, _PAGES_BEFORE_FAILURE, pages)
                if throttled:
                    _mark_throttled_burst(exc)
                raise
            continue
        failures = 0
        pages += 1
        items, _, page_token, _ = _parse_page(params, data)
        for message in items:
            message[_CONVERSATION_ID_FIELD] = conversation_id
        messages.extend(items)
        # An empty page can still carry a token; only the token ends it.
        # The list walk's glitch-page guard cannot apply here: it needs a
        # trusted total_count to prove rows remain, and this endpoint
        # reports none, so a page that ends a thread early is
        # indistinguishable from its real last page.
        if not page_token:
            return messages, pages


def _newest_copy_per_conversation(
    rows: list[dict],
) -> tuple[list[dict], int]:
    """One row per conversation id, and how many rows had no id at all.

    A conversation that moved mid-walk is served twice, once from before the
    move and once from after. Keeping the copy with the newer message keeps
    the gate from comparing against a message that has since been replaced.
    """

    newest: dict[str, dict] = {}
    without_id = 0
    for row in rows:
        conversation_id = row.get("id")
        if not conversation_id:
            without_id += 1
            continue
        key = str(conversation_id)
        kept = newest.get(key)
        if kept is None or _rank(row) > _rank(kept):
            newest[key] = row
    return list(newest.values()), without_id


def _warn_if_rows_fell_past_the_cap(
    context: dagster.AssetExecutionContext,
    *,
    rows_served: int,
    oldest_activity: Optional[int],
    previous_newest_activity: Optional[int],
) -> None:
    """A warning when this walk may have missed conversations past the cap.

    Both conditions are needed. A capped walk alone is every busy shop every
    run and would be ignored within a week. A capped walk whose oldest row is
    still newer than the newest one already stored was filled entirely by
    activity since the last walk, so it cannot show whether anything else
    moved in that window; anything that did fell past the cap unseen. It is
    evidence of a likely gap, not proof of one: a window that only just
    filled the cap looks the same and loses nothing. The cap counts rows,
    and a conversation can fill more than one, so this says nothing exact
    about how many conversations moved.

    Compares the oldest and newest across the whole set rather than the
    first or last row, because the list's order is not reliable.
    """

    if (
        rows_served < tiktok_constants.CONVERSATION_LIST_ROW_CAP
        or oldest_activity is None
        or previous_newest_activity is None
        or oldest_activity <= previous_newest_activity
    ):
        return
    context.log.warning(
        "Conversation list returned %s rows, its cap, and its oldest activity "
        "(%s) is newer than the newest already stored (%s): the whole cap "
        "was filled by activity since the last walk, so anything else that "
        "moved in that window fell past it and cannot be reached. The "
        "endpoint takes no date parameter and ignores sort_order. If this "
        "repeats, walk this shop more often; see "
        "HIGH_VOLUME_CONVERSATION_SHOPS.",
        rows_served,
        oldest_activity,
        previous_newest_activity,
    )


def _newest_activity(row: dict[str, Any]) -> Optional[int]:
    """When a conversation's newest message was sent, in epoch seconds."""

    latest = row.get("latest_message")
    if not isinstance(latest, dict):
        return None
    created = latest.get("create_time")
    try:
        return int(created) if created is not None else None
    except (TypeError, ValueError):
        return None


def _recency(row: dict[str, Any]) -> Optional[int]:
    """When a conversation's newest message was sent, in microseconds.

    The message's ``index`` where it has one: a microsecond timestamp whose
    seconds match ``create_time`` (one second later on under 1% of messages
    measured), so two messages sent in the same second still order.
    Otherwise ``create_time`` scaled to the same unit. ``None`` when the row
    names no newest message at all. Used both to pick between two copies of
    a conversation and as its stamped ``update_time``, so the download and
    the merge always agree on which snapshot is newer.
    """

    latest = row.get("latest_message")
    index = latest.get("index") if isinstance(latest, dict) else None
    try:
        if index is not None:
            return int(index)
    except (TypeError, ValueError):
        pass
    activity = _newest_activity(row)
    return None if activity is None else activity * 1_000_000


def _rank(row: dict[str, Any]) -> int:
    """:func:`_recency`, ranking a row without one below any other."""

    recency = _recency(row)
    return -1 if recency is None else recency
