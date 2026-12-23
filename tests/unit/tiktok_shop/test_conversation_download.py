"""Unit tests for the TikTok Shop customer-service conversation downloads."""

from __future__ import annotations

import json
import pathlib
from typing import Any, Callable
from unittest import mock

import pytest

from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop.assets import _conversation_download, utils

_CD = "sharkninja.tiktok_shop.assets._conversation_download"
_UTILS = "sharkninja.tiktok_shop.assets.utils"


def _creds() -> utils.ApiCredentials:
    return utils.ApiCredentials("tok", "key", "secret", "cipher")


def _api_error(
    code: int, status_code: int, *, retryable: bool = False, **payload: str
) -> utils.TikTokAPIError:
    return utils.TikTokAPIError(
        f"API Error: {code}",
        metadata=utils._TikTokErrorMetadata(
            status_code=status_code, payload={"code": code, **payload}
        ),
        retryable=retryable,
    )


def _server_error() -> utils.TikTokAPIError:
    """What the endpoint answers for a conversation it cannot serve.

    HTTP 500 with code 36009003, which ``error_from_response`` marks
    retryable like any 5xx.
    """

    return _api_error(36009003, 500, retryable=True)


def _info(context: mock.MagicMock) -> list[str]:
    return [
        call.args[0] % call.args[1:] for call in context.log.info.mock_calls
    ]


def _warnings(context: mock.MagicMock) -> list[str]:
    return [
        call.args[0] % call.args[1:] for call in context.log.warning.mock_calls
    ]


# ── the conversation list ─────────────────────────────────────────────────


def _conversation(conversation_id: str, newest: int | None = 100) -> dict:
    """One list row in the live shape: no ``update_time``, newest embedded."""

    row: dict[str, Any] = {"id": conversation_id, "participant_count": 2}
    if newest is not None:
        row["latest_message"] = {
            "id": f"m-{conversation_id}-{newest}",
            "create_time": newest,
        }
    return row


def _list_page(rows: list[dict], token: str | None) -> dict:
    return {
        "code": 0,
        "data": {"conversations": rows, "next_page_token": token},
    }


def _walk_list(
    tmp_path: pathlib.Path,
    pages: list[Any],
    *,
    previous: int | None = None,
    context: mock.MagicMock | None = None,
) -> tuple[list[dict], mock.MagicMock, mock.MagicMock]:
    """The conversations written, the context, and the patched fetch."""

    context = context or mock.MagicMock()
    with mock.patch(
        f"{_UTILS}._fetch_page", side_effect=pages
    ) as fetch, mock.patch(f"{_UTILS}.time.sleep"), mock.patch(
        f"{_UTILS}._BULK_RATE_LIMITER.apply_backoff"
    ):
        out = _conversation_download.download_conversations(
            context,
            _creds(),
            local_dir=str(tmp_path),
            previous_newest_activity=previous,
        )
    written = json.loads((out / "conversations.json").read_text())
    return written, context, fetch


def test_the_walk_follows_every_page_token(tmp_path: pathlib.Path) -> None:
    """Every page is walked and its rows land, in one file."""

    written, _, fetch = _walk_list(
        tmp_path,
        [
            _list_page([_conversation("a"), _conversation("b")], "t2"),
            _list_page([_conversation("c")], "t3"),
            _list_page([_conversation("d")], None),
        ],
    )

    assert fetch.call_count == 3
    assert [row["id"] for row in written] == ["a", "b", "c", "d"]
    assert sorted(p.name for p in tmp_path.glob("*.json")) == [
        "conversations.json"
    ]


def test_an_empty_page_mid_walk_does_not_end_the_walk(
    tmp_path: pathlib.Path,
) -> None:
    """A page can hold no rows while its token still points further.

    Rows can follow an empty page, so only the token ends a walk; ending on
    the empty page would drop everything after it.
    """

    written, _, fetch = _walk_list(
        tmp_path,
        [
            _list_page([_conversation("a")], "t2"),
            _list_page([], "t3"),
            _list_page([_conversation("b")], None),
        ],
    )

    assert fetch.call_count == 3
    assert [row["id"] for row in written] == ["a", "b"]


def test_a_page_with_no_token_ends_the_walk(tmp_path: pathlib.Path) -> None:
    """A page with no token is the last page; nothing after it is fetched."""

    written, _, fetch = _walk_list(
        tmp_path,
        [
            _list_page([_conversation("a")], None),
            _list_page([_conversation("never")], None),
        ],
    )

    assert fetch.call_count == 1
    assert [row["id"] for row in written] == ["a"]


def test_a_transient_server_error_is_retried_on_the_same_token(
    tmp_path: pathlib.Path,
) -> None:
    """A transient 500 mid-walk must not cut the list short.

    The retry must reissue the page that failed, not move on, or the rows
    on that page are skipped with nothing to say so.
    """

    written, _, fetch = _walk_list(
        tmp_path,
        [
            _list_page([_conversation("a")], "t2"),
            _server_error(),
            _list_page([_conversation("b")], None),
        ],
    )

    tokens = [call.args[2] for call in fetch.call_args_list]
    assert tokens == [None, "t2", "t2"]
    assert [row["id"] for row in written] == ["a", "b"]


def test_a_conversation_served_twice_keeps_its_newest_copy(
    tmp_path: pathlib.Path,
) -> None:
    """A conversation that moves mid-walk is served before and after.

    The rows carry no ``update_time``, so the merge cannot order the copies
    itself; whichever it kept would decide which message the gate compares
    against. The newer copy is the only one that is still true.
    """

    written, context, _ = _walk_list(
        tmp_path,
        [
            _list_page([_conversation("a", 100), _conversation("b")], "t2"),
            _list_page([_conversation("a", 200)], "t3"),
            _list_page([_conversation("a", 150)], None),
        ],
    )

    assert [row["id"] for row in written] == ["a", "b"]
    assert written[0]["latest_message"]["create_time"] == 200
    assert any(
        "4 rows, 2 unique conversations, 2 duplicates" in line
        for line in _info(context)
    )


@pytest.mark.parametrize("stale_first", [True, False])
def test_a_same_second_tie_keeps_the_later_message(
    tmp_path: pathlib.Path, stale_first: bool
) -> None:
    """Two copies can name different newest messages sent in one second.

    ``create_time`` alone ties, and the first-seen copy would win whichever
    it was. If that is the stale copy and its message is already stored, the
    gate skips a conversation that has moved. The finer ``index`` decides.
    """

    stale = _conversation("a", 100)
    stale["latest_message"].update(id="m-old", index="100000001")
    fresh = _conversation("a", 100)
    fresh["latest_message"].update(id="m-new", index="100000002")
    copies = [stale, fresh] if stale_first else [fresh, stale]

    written, _, _ = _walk_list(
        tmp_path,
        [_list_page([copies[0]], "t2"), _list_page([copies[1]], None)],
    )

    assert [row["latest_message"]["id"] for row in written] == ["m-new"]


def test_each_conversation_is_stamped_with_its_newest_activity(
    tmp_path: pathlib.Path,
) -> None:
    """The shared merge orders snapshots of a row by ``update_time``.

    A conversation carries none, so without the stamp a slower overlapping
    run could write an older snapshot over a newer one and the gate would
    compare against a message that has since been replaced.
    """

    written, _, _ = _walk_list(
        tmp_path,
        [_list_page([_conversation("a", 100), _conversation("b", 250)], None)],
    )

    assert {row["id"]: row["update_time"] for row in written} == {
        "a": 100_000_000,
        "b": 250_000_000,
    }


def test_the_stamp_keeps_two_messages_from_one_second_in_order(
    tmp_path: pathlib.Path,
) -> None:
    """Whole seconds would stamp both snapshots equal and let the merge keep
    either; the message's microsecond index keeps the later one ahead."""

    row = _conversation("a", 100)
    row["latest_message"]["index"] = "100000002"

    written, _, _ = _walk_list(tmp_path, [_list_page([row], None)])

    assert written[0]["update_time"] == 100000002


def test_a_conversation_update_time_from_the_api_is_kept(
    tmp_path: pathlib.Path,
) -> None:
    """If the endpoint ever sends its own ``update_time``, it wins."""

    row = _conversation("a", 100)
    row["update_time"] = 999

    written, _, _ = _walk_list(tmp_path, [_list_page([row], None)])

    assert written[0]["update_time"] == 999


def test_a_row_without_an_id_is_dropped_and_reported(
    tmp_path: pathlib.Path,
) -> None:
    """A row with no id cannot be merged on its key.

    Inserted unkeyed it would gain another copy on every run, and the
    duplicate check -- which counts only keyed rows -- would never see it.
    """

    written, context, _ = _walk_list(
        tmp_path,
        [_list_page([_conversation("a"), {"participant_count": 2}], None)],
    )

    assert [row["id"] for row in written] == ["a"]
    assert any("no id" in line for line in _warnings(context))


@pytest.mark.parametrize(
    ("rows", "previous", "warns"),
    [
        # At the cap, and every row newer than anything stored: a likely gap.
        pytest.param([300, 400, 500], 250, True, id="capped-and-past"),
        # At the cap, but overlapping what is stored: nothing was missed.
        pytest.param([200, 400, 500], 250, False, id="capped-overlapping"),
        # At the cap, its oldest row the newest one stored: still overlapping.
        pytest.param([250, 400, 500], 250, False, id="capped-touching"),
        # Under the cap: the list is the shop's whole history.
        pytest.param([300, 400], 250, False, id="under-the-cap"),
        # A first load has nothing to compare against.
        pytest.param([300, 400, 500], None, False, id="first-load"),
    ],
)
def test_the_gap_warning_fires_only_on_a_likely_gap(
    tmp_path: pathlib.Path,
    rows: list[int],
    previous: int | None,
    warns: bool,
) -> None:
    """The one condition worth a human: a likely loss past the cap.

    A capped walk alone is every busy shop every run and would be ignored.
    The cap is shrunk to three rows here so the cases stay readable.
    """

    page = _list_page(
        [_conversation(f"c{i}", time) for i, time in enumerate(rows)], None
    )
    with mock.patch.object(tiktok_constants, "CONVERSATION_LIST_ROW_CAP", 3):
        _, context, _ = _walk_list(tmp_path, [page], previous=previous)

    gap_warnings = [
        line for line in _warnings(context) if "HIGH_VOLUME" in line
    ]
    assert bool(gap_warnings) is warns


def test_the_cap_is_counted_in_rows_served_not_unique_conversations(
    tmp_path: pathlib.Path,
) -> None:
    """A capped list repeats a few conversations, so it is never 1,000 unique.

    A conversation can fill more than one row, so the rows served and the
    distinct conversations differ. Counting distinct ids against the cap
    would mean the gap warning could never fire on a real shop.
    """

    page = _list_page(
        [_conversation("a", 300), _conversation("a", 300)]
        + [_conversation("b", 400)],
        None,
    )
    with mock.patch.object(tiktok_constants, "CONVERSATION_LIST_ROW_CAP", 3):
        _, context, _ = _walk_list(tmp_path, [page], previous=250)

    assert any("HIGH_VOLUME" in line for line in _warnings(context))


def test_an_older_copy_of_a_moved_conversation_counts_toward_the_gap_check(
    tmp_path: pathlib.Path,
) -> None:
    """The older copy is dropped from the output, but it was served.

    It shows the walk reached back past the stored watermark, so the
    capped list overlapped the last one and nothing is likely lost.
    """

    page = _list_page(
        [_conversation("a", 500), _conversation("b", 400)]
        + [_conversation("a", 200)],
        None,
    )
    with mock.patch.object(tiktok_constants, "CONVERSATION_LIST_ROW_CAP", 3):
        _, context, _ = _walk_list(tmp_path, [page], previous=250)

    assert not any("HIGH_VOLUME" in line for line in _warnings(context))


def test_a_capped_list_with_an_undated_row_is_not_called_a_gap(
    tmp_path: pathlib.Path,
) -> None:
    """A row naming no newest message could be the oldest one served, so the
    cap is not proven to be filled by activity since the last walk."""

    page = _list_page(
        [_conversation("a", 500), _conversation("b", 400)]
        + [_conversation("c", None)],
        None,
    )
    with mock.patch.object(tiktok_constants, "CONVERSATION_LIST_ROW_CAP", 3):
        _, context, _ = _walk_list(tmp_path, [page], previous=250)

    assert not any("HIGH_VOLUME" in line for line in _warnings(context))


def test_a_shop_with_no_conversations_writes_an_empty_array(
    tmp_path: pathlib.Path,
) -> None:
    """A quiet storefront can have no conversations at all.

    The two Polish storefronts held 10 and 50 on their first load, and a
    shop with none is just as correct. The file must still exist so the
    upload, stage and merge run end to end and load nothing.
    """

    written, context, _ = _walk_list(tmp_path, [_list_page([], None)])

    assert written == []
    assert not any("HIGH_VOLUME" in line for line in _warnings(context))


def test_stale_files_are_cleared_before_the_walk(
    tmp_path: pathlib.Path,
) -> None:
    """The S3 upload sends every JSON file in the directory.

    A file left over from an earlier run would be uploaded and merged again,
    putting a stale copy of a conversation back over the current one.
    """

    (tmp_path / "conversations_page_9.json").write_text("[]")
    (tmp_path / "leftover.json").write_text("[]")

    _walk_list(tmp_path, [_list_page([_conversation("a")], None)])

    assert sorted(p.name for p in tmp_path.glob("*.json")) == [
        "conversations.json"
    ]


def test_the_list_request_names_the_shop_and_asks_for_full_pages(
    tmp_path: pathlib.Path,
) -> None:
    """Twenty is the endpoint's ceiling; one more is rejected outright.

    No date or sort parameter is sent: the endpoint drops the first and
    ignores the second, so either would only mislead a reader.
    """

    _, _, fetch = _walk_list(tmp_path, [_list_page([], None)])

    params = fetch.call_args.args[1]
    assert params.uri.endswith("/customer_service/202309/conversations")
    assert params.item_field == "conversations"
    assert dict(params.extra_query) == {
        "shop_cipher": "cipher",
        "page_size": "20",
    }
    assert fetch.call_args.args[3] == 20


# ── the message walk ──────────────────────────────────────────────────────


def _message_page(
    conversation_id: str, count: int, token: str | None, start: int = 0
) -> dict:
    """A page of messages in the live shape: no conversation id on them."""

    return {
        "code": 0,
        "data": {
            "messages": [
                {"id": f"{conversation_id}-{start + i}", "type": "TEXT"}
                for i in range(count)
            ],
            "next_page_token": token,
        },
    }


def _router(
    threads: dict[str, list[Any]],
) -> Callable[..., dict]:
    """A fake ``_fetch_page`` answering each conversation from its own queue.

    Each queue entry is a page to return or an exception to raise, consumed
    in order, so a test reads as "this conversation does this".
    """

    def fetch(
        _auth: utils.ApiCredentials,
        params: utils.DownloadParams,
        _token: str | None,
        _size: int,
    ) -> dict:
        conversation_id = params.uri.rsplit("/", 2)[-2]
        outcome = threads[conversation_id].pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    return fetch


def _walk_messages(
    tmp_path: pathlib.Path,
    threads: dict[str, list[Any]],
    *,
    context: mock.MagicMock | None = None,
) -> tuple[list[dict], mock.MagicMock, mock.MagicMock]:
    """The messages written, the context, and the patched fetch."""

    context = context or mock.MagicMock()
    with mock.patch(
        f"{_CD}._fetch_page", side_effect=_router(threads)
    ) as fetch, mock.patch(f"{_UTILS}.time.sleep"), mock.patch(
        f"{_UTILS}._BULK_RATE_LIMITER.apply_backoff"
    ):
        out = _conversation_download.download_conversation_messages(
            context, _creds(), list(threads), local_dir=str(tmp_path)
        )
    written = json.loads((out / "messages.json").read_text())
    return written, context, fetch


def _metadata(context: mock.MagicMock) -> dict:
    return context.add_output_metadata.call_args.args[0]


def test_every_message_is_stamped_with_its_conversation_id(
    tmp_path: pathlib.Path,
) -> None:
    """The payload names no conversation, so without the stamp the messages
    table could never be joined back to the conversations it belongs to."""

    written, _, _ = _walk_messages(
        tmp_path,
        {
            "a": [_message_page("a", 2, "t"), _message_page("a", 1, None, 2)],
            "b": [_message_page("b", 2, "t"), _message_page("b", 1, None, 2)],
        },
    )

    assert len(written) == 6
    for message in written:
        assert message["conversation_id"] == message["id"].split("-")[0]


def test_a_conversation_that_fails_mid_walk_contributes_nothing(
    tmp_path: pathlib.Path,
) -> None:
    """The gate counts a conversation complete once its newest message is
    stored, and the newest message is on the first page. Keeping page one of
    a walk that died on page two would mark it complete for good, with its
    older messages never fetched and the run still green."""

    attempts = tiktok_constants.API_ERROR_MAX_RETRIES + 1
    written, context, _ = _walk_messages(
        tmp_path,
        {
            "a": [_message_page("a", 2, "t"), _message_page("a", 1, None, 2)],
            "b": [_message_page("b", 10, "t")] + [_server_error()] * attempts,
            "c": [_message_page("c", 1, None)],
        },
    )

    assert {m["conversation_id"] for m in written} == {"a", "c"}
    assert not any(m["id"].startswith("b-") for m in written)
    assert _metadata(context)["conversations_failed"] == 1
    assert any("b abandoned" in line for line in _warnings(context))


def test_a_conversation_is_walked_to_its_end_with_no_page_cap(
    tmp_path: pathlib.Path,
) -> None:
    """A conversation of any depth is walked to its last page; 51 here,
    past the deepest measured live (50).

    A page cap would end that walk cleanly but incomplete, and since the
    newest message is on page one the gate would never select it again.
    """

    pages = [
        _message_page("a", 10, f"t{i}", start=10 * i) for i in range(50)
    ] + [_message_page("a", 8, None, start=500)]

    written, context, fetch = _walk_messages(tmp_path, {"a": pages})

    assert fetch.call_count == 51
    assert len(written) == 508
    assert _metadata(context)["max_pages_in_one_conversation"] == 51


def test_an_empty_page_mid_conversation_does_not_end_it(
    tmp_path: pathlib.Path,
) -> None:
    """The same structural empty page the list shows, inside one thread."""

    written, _, fetch = _walk_messages(
        tmp_path,
        {
            "a": [
                _message_page("a", 2, "t2"),
                _message_page("a", 0, "t3"),
                _message_page("a", 1, None, start=2),
            ]
        },
    )

    assert fetch.call_count == 3
    assert [m["id"] for m in written] == ["a-0", "a-1", "a-2"]


def test_a_conversation_the_endpoint_cannot_serve_is_retried_then_left(
    tmp_path: pathlib.Path,
) -> None:
    """A conversation the endpoint cannot serve answers HTTP 500 every time.

    It is retried like any 5xx, then left behind so the conversations after
    it still land. It stays unstored, so it is selected again next run.
    """

    attempts = tiktok_constants.API_ERROR_MAX_RETRIES + 1
    written, context, fetch = _walk_messages(
        tmp_path,
        {
            "a": [_message_page("a", 1, None)],
            "stuck": [_server_error()] * attempts,
            "c": [_message_page("c", 1, None)],
        },
    )

    assert fetch.call_count == 1 + attempts + 1
    assert {m["conversation_id"] for m in written} == {"a", "c"}
    assert _metadata(context)["conversations_failed"] == 1


def test_a_failure_mid_conversation_retries_the_same_page(
    tmp_path: pathlib.Path,
) -> None:
    """A 500 on page two must reissue page two, not restart or skip ahead.

    Restarting would duplicate page one's messages in the file; skipping
    ahead would drop page two's while the walk still ends cleanly, so the
    conversation would be stored incomplete and never selected again.
    """

    written, _, fetch = _walk_messages(
        tmp_path,
        {
            "a": [
                _message_page("a", 2, "t2"),
                _server_error(),
                _message_page("a", 1, None, start=2),
            ]
        },
    )

    assert [call.args[2] for call in fetch.call_args_list] == [
        None,
        "t2",
        "t2",
    ]
    assert [m["id"] for m in written] == ["a-0", "a-1", "a-2"]


def test_a_conversation_with_no_messages_is_not_a_failure(
    tmp_path: pathlib.Path,
) -> None:
    """A conversation with no ``latest_message`` is walked anyway.

    The endpoint answers with an empty page. That is a complete walk of an
    empty thread, so it must not count against the failure budget.
    """

    written, context, _ = _walk_messages(
        tmp_path, {"a": [_message_page("a", 0, None)]}
    )

    assert written == []
    assert _metadata(context)["conversations_walked"] == 1
    assert _metadata(context)["conversations_failed"] == 0
    assert any("no messages" in line for line in _warnings(context))


def test_an_empty_selection_writes_an_empty_file_without_calling_the_api(
    tmp_path: pathlib.Path,
) -> None:
    """A quiet shop, or a run straight after a complete one, owes nothing.

    The file must still exist for the upload and merge to run as no-ops.
    """

    written, context, fetch = _walk_messages(tmp_path, {})

    assert written == []
    fetch.assert_not_called()
    assert _metadata(context)["conversations_requested"] == 0


def test_the_run_stops_once_too_many_conversations_fail(
    tmp_path: pathlib.Path,
) -> None:
    """A failing API fails every conversation, each after its retries.

    Stopping past the budget keeps what was already walked rather than
    spending a retry budget on every remaining conversation. Twenty
    selected gives the floor of two, so the third failure stops the run.
    """

    attempts = tiktok_constants.API_ERROR_MAX_RETRIES + 1
    threads: dict[str, list[Any]] = {"ok": [_message_page("ok", 1, None)]}
    for i in range(19):
        threads[f"bad{i}"] = [_server_error()] * attempts

    written, context, fetch = _walk_messages(tmp_path, threads)

    assert fetch.call_count == 1 + 3 * attempts
    assert [m["conversation_id"] for m in written] == ["ok"]
    assert any("Stopping early" in line for line in _warnings(context))


def test_the_run_stops_after_a_streak_of_throttled_conversations(
    tmp_path: pathlib.Path,
) -> None:
    """A spent quota throttles every conversation, each one only after its
    full retry budget. Stopping after a streak keeps what was walked rather
    than paying that budget for a tenth of a large run."""

    streak = tiktok_constants.DETAIL_MAX_CONSECUTIVE_THROTTLES
    attempts = tiktok_constants.API_ERROR_MAX_RETRIES + 1
    threads: dict[str, list[Any]] = {"ok": [_message_page("ok", 1, None)]}
    for i in range(200):
        threads[f"slow{i}"] = [_api_error(36009002, 429, retryable=True)] * (
            attempts
        )

    written, context, fetch = _walk_messages(tmp_path, threads)

    assert fetch.call_count == 1 + streak * attempts
    assert [m["conversation_id"] for m in written] == ["ok"]
    assert any("throttled" in line for line in _warnings(context))


def test_a_throttling_burst_that_ends_on_a_server_error_still_counts(
    tmp_path: pathlib.Path,
) -> None:
    """A burst reaches one conversation as interleaved 429s and 5xx, so its
    last response is often a 5xx. Judged by that alone, every conversation
    would reset the streak and a spent quota would never stop the run."""

    streak = tiktok_constants.DETAIL_MAX_CONSECUTIVE_THROTTLES
    attempts = tiktok_constants.API_ERROR_MAX_RETRIES + 1
    burst = [_api_error(36009002, 429, retryable=True)] * (attempts - 1)
    threads: dict[str, list[Any]] = {"ok": [_message_page("ok", 1, None)]}
    for i in range(200):
        threads[f"slow{i}"] = burst + [_server_error()]

    written, _, fetch = _walk_messages(tmp_path, threads)

    assert fetch.call_count == 1 + streak * attempts
    assert [m["conversation_id"] for m in written] == ["ok"]


def test_a_quota_spent_from_the_start_fails_the_run(
    tmp_path: pathlib.Path,
) -> None:
    """On a large run the streak stops the walk long before the failure
    budget fills. Having walked nothing, writing an empty file would report
    success while the quota was spent, so the run fails instead."""

    attempts = tiktok_constants.API_ERROR_MAX_RETRIES + 1
    throttled = [_api_error(36009002, 429, retryable=True)] * attempts
    threads = {f"slow{i}": list(throttled) for i in range(1000)}

    with pytest.raises(RuntimeError, match="throttled in a row"):
        _walk_messages(tmp_path, threads)


def test_a_completed_walk_breaks_a_throttling_streak(
    tmp_path: pathlib.Path,
) -> None:
    """Only throttling back to back means the quota is spent. A walk that
    completes between throttled conversations shows it is not, so the
    streak starts again and the run carries on."""

    streak = tiktok_constants.DETAIL_MAX_CONSECUTIVE_THROTTLES
    attempts = tiktok_constants.API_ERROR_MAX_RETRIES + 1
    throttled = [_api_error(36009002, 429, retryable=True)] * attempts
    threads: dict[str, list[Any]] = {}
    for i in range(streak - 1):
        threads[f"first{i}"] = list(throttled)
    threads["ok"] = [_message_page("ok", 1, None)]
    for i in range(streak - 1):
        threads[f"second{i}"] = list(throttled)
    # Enough selected that the ordinary failure budget sits above the 18
    # throttled ones, so only the streak can stop this run.
    for i in range(200):
        threads[f"after{i}"] = [_message_page(f"after{i}", 1, None)]

    written, _, _ = _walk_messages(tmp_path, threads)

    walked = {m["conversation_id"] for m in written}
    assert "ok" in walked and "after199" in walked


def test_a_run_that_walks_nothing_and_fails_past_the_budget_raises(
    tmp_path: pathlib.Path,
) -> None:
    """Every conversation failing is the API or the credentials.

    Writing an empty file would merge nothing and report success, which is
    the one outcome that hides a broken pipeline completely.
    """

    attempts = tiktok_constants.API_ERROR_MAX_RETRIES + 1
    threads = {f"bad{i}": [_server_error()] * attempts for i in range(5)}

    with pytest.raises(RuntimeError, match="Not one of the 5"):
        _walk_messages(tmp_path, threads)


def test_a_non_retryable_error_fails_the_run_at_once(
    tmp_path: pathlib.Path,
) -> None:
    """A rejected token or signature is not about one conversation.

    Counting it against the failure budget would let a quiet shop with a
    conversation or two outstanding report an empty success through an
    authentication outage, so it is raised as the other detail runs do.
    """

    threads: dict[str, list[Any]] = {
        "ok": [_message_page("ok", 1, None)],
        "bad": [_api_error(105002, 401)],
    }

    with pytest.raises(utils.TikTokAPIError, match="105002"):
        _walk_messages(tmp_path, threads)


@pytest.mark.parametrize("pages_first", [0, 1])
def test_a_conversation_the_endpoint_rejects_is_skipped(
    tmp_path: pathlib.Path, pages_first: int
) -> None:
    """The rejected conversation is skipped, the others are kept, and the
    log names the pages it walked."""

    rejected = _api_error(45101001, 200, request_id="REQ123")
    threads: dict[str, list[Any]] = {
        "ok1": [_message_page("ok1", 1, None)],
        "bad": [_message_page("bad", 1, "t")] * pages_first + [rejected],
        "ok2": [_message_page("ok2", 1, None)],
    }

    written, context, fetch = _walk_messages(tmp_path, threads)

    assert [m["conversation_id"] for m in written] == ["ok1", "ok2"]
    assert fetch.call_count == 3 + pages_first  # a rejection is not retried
    (warning,) = [w for w in _warnings(context) if "Conversation bad" in w]
    assert f"after {pages_first} pages" in warning
    assert "code=45101001" in warning and "request_id=REQ123" in warning


def test_a_lone_rejected_conversation_does_not_fail_the_run(
    tmp_path: pathlib.Path,
) -> None:
    """On a quiet shop it may be the only conversation owed."""

    written, context, _ = _walk_messages(
        tmp_path, {"bad": [_api_error(45101001, 200)]}
    )

    assert written == []
    assert _metadata(context)["conversations_failed"] == 1


@pytest.mark.parametrize(
    ("selected", "raises"),
    [
        # Two selected gives the floor budget of two: both failing is within
        # it, so the run succeeds with nothing walked.
        pytest.param(2, False, id="at-the-budget"),
        # Three selected, the same budget: the third failure is past it.
        pytest.param(3, True, id="one-past-the-budget"),
    ],
)
def test_a_walk_less_run_fails_only_past_its_failure_budget(
    tmp_path: pathlib.Path,
    selected: int,
    raises: bool,
) -> None:
    """The budget is a ceiling, not a trip wire: exactly that many failures
    with nothing walked is still a success, and one more is not."""

    attempts = tiktok_constants.API_ERROR_MAX_RETRIES + 1
    threads = {
        f"bad{i}": [_server_error()] * attempts for i in range(selected)
    }

    if raises:
        with pytest.raises(RuntimeError, match="Not one of the 3"):
            _walk_messages(tmp_path, threads)
    else:
        written, context, _ = _walk_messages(tmp_path, threads)
        assert written == []
        assert _metadata(context)["conversations_failed"] == 2


def test_a_lone_conversation_that_cannot_be_walked_does_not_fail_the_run(
    tmp_path: pathlib.Path,
) -> None:
    """On a quiet shop one stuck conversation may be all that is owed.

    Failing the run on it would turn red every night for as long as the
    conversation stays in the table, for a single thread.
    """

    attempts = tiktok_constants.API_ERROR_MAX_RETRIES + 1
    written, context, _ = _walk_messages(
        tmp_path, {"stuck": [_server_error()] * attempts}
    )

    assert written == []
    assert _metadata(context)["conversations_failed"] == 1


def test_progress_is_reported_every_hundred_conversations(
    tmp_path: pathlib.Path,
) -> None:
    """A first load walks for several minutes; silence looks like a hang,
    and a line per conversation would bury everything else."""

    threads = {f"c{i}": [_message_page(f"c{i}", 1, None)] for i in range(250)}

    _, context, _ = _walk_messages(tmp_path, threads)

    assert [
        line for line in _info(context) if line.startswith("Messages: ")
    ] == [
        "Messages: 100 of 250 conversations walked, 100 messages so far",
        "Messages: 200 of 250 conversations walked, 200 messages so far",
    ]


def test_the_message_request_asks_for_full_pages_and_no_sort(
    tmp_path: pathlib.Path,
) -> None:
    """Ten is the endpoint's ceiling. No sort is sent: an all-or-nothing walk
    does not care about order, and asking for one invites treating page one
    as special, which is how a page cap would creep back in."""

    _, _, fetch = _walk_messages(
        tmp_path, {"7123": [_message_page("7123", 1, None)]}
    )

    params = fetch.call_args.args[1]
    assert params.uri.endswith(
        "/customer_service/202309/conversations/7123/messages"
    )
    assert params.item_field == "messages"
    assert dict(params.extra_query) == {
        "shop_cipher": "cipher",
        "page_size": "10",
    }
    assert fetch.call_args.args[3] == 10


def test_stale_message_files_are_cleared_first(tmp_path: pathlib.Path) -> None:
    """A leftover file would be uploaded and merged again alongside today's."""

    (tmp_path / "leftover.json").write_text("[]")

    _walk_messages(tmp_path, {"a": [_message_page("a", 1, None)]})

    assert sorted(p.name for p in tmp_path.glob("*.json")) == ["messages.json"]
