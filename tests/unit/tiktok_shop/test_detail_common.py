"""Unit tests for TikTok per-item performance detail helpers."""

from __future__ import annotations

import datetime
import threading
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop.assets import _detail_common
from sharkninja.tiktok_shop.assets._detail_common import DetailFetcher
from sharkninja.tiktok_shop.assets.utils import (
    ApiCredentials,
    TikTokAPIError,
    _TikTokErrorMetadata,
)

_MODULE = "sharkninja.tiktok_shop.assets._detail_common"
# A throttled item keeps the wider burst budget once TikTok has rate limited
# it, so it costs an initial attempt plus API_ERROR_MAX_RETRIES retries.
_THROTTLED_ATTEMPTS = tiktok_constants.API_ERROR_MAX_RETRIES + 1
_AUTH = ApiCredentials("tok", "k", "s", "c")
_START = datetime.date(2025, 1, 1)
_END = datetime.date(2025, 1, 11)
_DATE_RANGE = (_START, _END)
_FETCHER = DetailFetcher(
    path_template="/analytics/202509/shop_skus/{item_id}/performance",
    id_field="sku_id",
    label="SKU",
)


# -- fetch_detail -----------------------------------------------------------


@patch(f"{_MODULE}._signed_get")
def test_fetch_detail_success(mock_get) -> None:
    mock_get.return_value = MagicMock(
        status_code=200,
        json=lambda: {"code": 0, "data": {"metric": 42}},
    )
    result = _FETCHER.fetch_detail(_AUTH, "sku1", _START, _END)
    assert result == {"code": 0, "data": {"metric": 42}}
    mock_get.assert_called_once()


@patch(f"{_MODULE}._signed_get")
def test_fetch_detail_http_500_raises(mock_get) -> None:
    mock_get.return_value = MagicMock(status_code=500, text="Internal Error")
    with pytest.raises(TikTokAPIError, match="500") as exc_info:
        _FETCHER.fetch_detail(_AUTH, "sku1", _START, _END)
    assert exc_info.value.retryable is True


@patch(f"{_MODULE}._signed_get")
def test_fetch_detail_http_429_retryable(mock_get) -> None:
    mock_get.return_value = MagicMock(status_code=429, text="Rate limited")
    with pytest.raises(TikTokAPIError) as exc_info:
        _FETCHER.fetch_detail(_AUTH, "sku1", _START, _END)
    assert exc_info.value.retryable is True


@patch(f"{_MODULE}._signed_get")
def test_fetch_detail_http_400_not_retryable(mock_get) -> None:
    mock_get.return_value = MagicMock(status_code=400, text="Bad Request")
    with pytest.raises(TikTokAPIError) as exc_info:
        _FETCHER.fetch_detail(_AUTH, "sku1", _START, _END)
    assert exc_info.value.retryable is False


@patch(f"{_MODULE}._signed_get")
def test_fetch_detail_nonzero_code_raises(mock_get) -> None:
    mock_get.return_value = MagicMock(
        status_code=200,
        json=lambda: {"code": 99, "message": "bad"},
    )
    with pytest.raises(TikTokAPIError, match="99"):
        _FETCHER.fetch_detail(_AUTH, "sku1", _START, _END)


@patch(f"{_MODULE}._signed_get")
def test_fetch_detail_retryable_tiktok_code(mock_get) -> None:
    mock_get.return_value = MagicMock(
        status_code=200,
        json=lambda: {"code": 36009002, "message": "rate limit"},
    )
    with pytest.raises(TikTokAPIError) as exc_info:
        _FETCHER.fetch_detail(_AUTH, "sku1", _START, _END)
    assert exc_info.value.retryable is True


# -- fetch_with_retry -------------------------------------------------------


@patch(f"{_MODULE}._signed_get")
def test_fetch_with_retry_success(mock_get) -> None:
    context = MagicMock()
    mock_get.return_value = MagicMock(
        status_code=200,
        json=lambda: {"code": 0, "data": {"metric": 1}},
    )
    result = _FETCHER.fetch_with_retry(context, _AUTH, "sku1", _DATE_RANGE)
    assert result == {"metric": 1, "sku_id": "sku1"}


@patch(f"{_MODULE}._signed_get")
def test_fetch_with_retry_not_found_skips(mock_get) -> None:
    context = MagicMock()
    mock_get.return_value = MagicMock(
        status_code=200,
        json=lambda: {"code": 28001007, "message": "not found"},
    )
    result = _FETCHER.fetch_with_retry(context, _AUTH, "sku1", _DATE_RANGE)
    assert result is None
    context.log.warning.assert_called()


@patch(f"{_MODULE}._signed_get")
def test_fetch_with_retry_invalid_date_skips(mock_get) -> None:
    context = MagicMock()
    mock_get.return_value = MagicMock(
        status_code=200,
        json=lambda: {
            "code": 28001022,
            "message": "invalid request params; "
            "detail:start time or end time is invalid.",
        },
    )
    result = _FETCHER.fetch_with_retry(context, _AUTH, "sku1", _DATE_RANGE)
    assert result is None
    context.log.warning.assert_called()


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_fetch_with_retry_retries_then_succeeds(
    mock_get, mock_limiter, mock_sleep
) -> None:
    context = MagicMock()
    fail_response = MagicMock(status_code=500, text="error")
    success_response = MagicMock(
        status_code=200,
        json=lambda: {"code": 0, "data": {"metric": 2}},
    )
    mock_get.side_effect = [fail_response, success_response]
    result = _FETCHER.fetch_with_retry(context, _AUTH, "sku1", _DATE_RANGE)
    assert result == {"metric": 2, "sku_id": "sku1"}
    assert mock_get.call_count == 2
    mock_sleep.assert_called_once()


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_fetch_with_retry_exhausts_retries(
    mock_get, mock_limiter, mock_sleep
) -> None:
    context = MagicMock()
    mock_get.return_value = MagicMock(status_code=500, text="error")
    with pytest.raises(TikTokAPIError):
        _FETCHER.fetch_with_retry(context, _AUTH, "sku1", _DATE_RANGE)
    assert mock_get.call_count == 4  # initial + 3 retries


@patch(f"{_MODULE}._signed_get")
def test_fetch_with_retry_non_retryable_raises_immediately(mock_get) -> None:
    context = MagicMock()
    mock_get.return_value = MagicMock(status_code=400, text="bad")
    with pytest.raises(TikTokAPIError):
        _FETCHER.fetch_with_retry(context, _AUTH, "sku1", _DATE_RANGE)
    assert mock_get.call_count == 1


# -- fetch_for_range ---------------------------------------------------------


@patch(f"{_MODULE}._signed_get")
def test_fetch_for_range_collects_results(mock_get) -> None:
    context = MagicMock()
    mock_get.return_value = MagicMock(
        status_code=200,
        json=lambda: {"code": 0, "data": {"metric": 5}},
    )
    outcome = _FETCHER.fetch_for_range(context, _AUTH, ["a", "b"], _DATE_RANGE)
    assert len(outcome.records) == 2
    assert outcome.records[0]["sku_id"] == "a"
    assert outcome.records[1]["sku_id"] == "b"
    assert outcome.skipped == []
    assert outcome.failed == []


@patch(f"{_MODULE}._signed_get")
def test_fetch_for_range_tracks_skipped(mock_get) -> None:
    """A skippable code is a skip, never a failure."""

    context = MagicMock()
    mock_get.return_value = MagicMock(
        status_code=200,
        json=lambda: {"code": 28001007, "message": "not found"},
    )
    outcome = _FETCHER.fetch_for_range(context, _AUTH, ["a", "b"], _DATE_RANGE)
    assert outcome.records == []
    assert outcome.skipped == ["a", "b"]
    assert outcome.failed == []


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_fetch_for_range_skips_item_after_retries_exhausted(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """A persistent 504 timeout on one item should not fail the asset."""

    context = MagicMock()
    timeout_response = MagicMock(
        status_code=504,
        text='{"code":36009007,"message":"Request timeout"}',
    )
    success_response = MagicMock(
        status_code=200,
        json=lambda: {"code": 0, "data": {"metric": 7}},
    )
    # "a" always times out (initial + 3 retries = 4 calls); the rest succeed.
    # Twenty items keeps that single loss inside the tolerated budget.
    items = ["a"] + [f"ok{n}" for n in range(19)]
    mock_get.side_effect = [timeout_response] * 4 + [success_response] * 19

    outcome = _FETCHER.fetch_for_range(context, _AUTH, items, _DATE_RANGE)

    assert outcome.failed == ["a"]
    assert outcome.skipped == []
    assert len(outcome.records) == 19
    context.log.warning.assert_called()


@patch(f"{_MODULE}._signed_get")
def test_fetch_for_range_non_retryable_error_still_raises(mock_get) -> None:
    """Non-retryable errors (e.g. auth failures) must not be swallowed."""

    context = MagicMock()
    mock_get.return_value = MagicMock(status_code=400, text="bad")
    with pytest.raises(TikTokAPIError):
        _FETCHER.fetch_for_range(context, _AUTH, ["a", "b"], _DATE_RANGE)


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_fetch_for_range_service_outage_500_still_raises(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """A service-wide 5xx outage must fail fast, not skip items."""

    context = MagicMock()
    mock_get.return_value = MagicMock(
        status_code=500, text='{"message":"Internal Error"}'
    )
    with pytest.raises(TikTokAPIError) as exc_info:
        _FETCHER.fetch_for_range(context, _AUTH, ["a", "b"], _DATE_RANGE)
    assert exc_info.value.status_code == 500


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_fetch_for_range_records_exhausted_throttling_as_failed(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """A throttled item drops out instead of discarding the whole run.

    Safe only because the detail load merges on the item id, so an item that
    is not refetched keeps the row it already had. ``verify_detail_
    completeness`` no longer refuses a thin result for that reason; it fails
    only a run that retrieved nothing at all.
    """

    context = MagicMock()
    throttled = MagicMock(
        status_code=429, headers={}, text="Rate limited", json=dict
    )
    ok = MagicMock(
        status_code=200, headers={}, json=lambda: {"code": 0, "data": {}}
    )
    items = ["a"] + [f"ok{n}" for n in range(19)]
    mock_get.side_effect = [throttled] * _THROTTLED_ATTEMPTS + [ok] * 19
    outcome = _FETCHER.fetch_for_range(context, _AUTH, items, _DATE_RANGE)
    assert outcome.failed == ["a"]
    assert len(outcome.records) == 19
    assert outcome.skipped == []


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_fetch_for_range_stops_early_but_keeps_progress(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """A degraded API stops the run without discarding what it fetched.

    Each failure costs a full retry budget of sleeps against a quota shared
    with every other shop, so continuing is wasteful. Raising would be worse
    still: the load merges on the item id, so the items already fetched are
    real progress, and the rest simply stay outstanding for the next run.
    """

    throttled = MagicMock(
        status_code=429, headers={}, text="Rate limited", json=dict
    )
    ok = MagicMock(
        status_code=200, headers={}, json=lambda: {"code": 0, "data": {}}
    )
    # Two successes, then sustained throttling past the budget of 2.
    mock_get.side_effect = [ok] * 2 + [throttled] * (3 * _THROTTLED_ATTEMPTS)
    outcome = _FETCHER.fetch_for_range(
        MagicMock(), _AUTH, [f"item{n}" for n in range(20)], _DATE_RANGE
    )
    assert len(outcome.records) == 2
    assert len(outcome.failed) == 3
    # It stopped rather than paying the retry budget for all twenty.
    assert mock_get.call_count == 2 + 3 * _THROTTLED_ATTEMPTS


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_fetch_for_range_records_tiktok_rate_limit_code_as_failed(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """Code 36009002 behaves like a 429: the item drops out, run continues."""

    context = MagicMock()
    throttled = MagicMock(
        status_code=200,
        headers={},
        json=lambda: {"code": 36009002, "message": "rate limit"},
    )
    ok = MagicMock(
        status_code=200, headers={}, json=lambda: {"code": 0, "data": {}}
    )
    items = ["a"] + [f"ok{n}" for n in range(19)]
    mock_get.side_effect = [throttled] * _THROTTLED_ATTEMPTS + [ok] * 19
    outcome = _FETCHER.fetch_for_range(context, _AUTH, items, _DATE_RANGE)
    assert outcome.failed == ["a"]
    assert len(outcome.records) == 19


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_throttled_item_keeps_the_wider_budget(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """One 429 widens the budget for the 5xx that follow in the same burst.

    A throttling burst reaches a single item as interleaved 429s and 5xx.
    Scoring those 5xx against the narrow per-item budget would fail the
    asset mid-burst, which is the prod failure this budget exists for.
    """

    context = MagicMock()
    throttled = MagicMock(
        status_code=429,
        headers={},
        text='{"code":36009002}',
        json=lambda: {"code": 36009002},
    )
    server_error = MagicMock(
        status_code=500, headers={}, text="boom", json=lambda: {}
    )
    success = MagicMock(
        status_code=200,
        headers={},
        json=lambda: {"code": 0, "data": {"metric": 1}},
    )
    # 429 then three 500s would exhaust the narrow budget of 3; the wider
    # budget of 5 lets the item recover.
    mock_get.side_effect = [throttled, server_error, server_error, success]

    detail = _FETCHER.fetch_with_retry(context, _AUTH, "a", _DATE_RANGE)

    assert detail is not None
    assert detail["sku_id"] == "a"
    assert mock_get.call_count == 4


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_non_200_keeps_the_tiktok_payload_code(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """A skippable code arriving with a non-200 is still recognised.

    The code used to be discarded on non-200 responses, so an out-of-range
    item was retried and then raised, failing the whole asset.
    """

    context = MagicMock()
    mock_get.return_value = MagicMock(
        status_code=400,
        headers={},
        text='{"code":28001022}',
        json=lambda: {"code": 28001022, "message": "invalid date"},
    )
    assert _FETCHER.fetch_with_retry(context, _AUTH, "a", _DATE_RANGE) is None
    assert mock_get.call_count == 1


# -- verify_detail_completeness ---------------------------------------------


def _outcome(records=(), skipped=(), failed=()):
    return _detail_common.DetailResults(
        list(records), list(skipped), list(failed)
    )


def test_completeness_ignores_skipped_items() -> None:
    """A young shop whose items predate the window must not fail the run.

    Skips mean the item is newer than the requested window or gone, so no
    run would ever have retrieved it; only failures indicate a bad rebuild.
    """

    context = MagicMock()
    requested = [f"item{n}" for n in range(100)]
    _detail_common.verify_detail_completeness(
        context,
        "Video",
        requested,
        _outcome(records=[{"video_id": "item0"}], skipped=requested[:40]),
    )
    context.log.warning.assert_not_called()


def test_completeness_allows_a_few_failed_items() -> None:
    """A handful of items lost to retries still keeps the rest."""

    context = MagicMock()
    requested = [f"item{n}" for n in range(100)]
    _detail_common.verify_detail_completeness(
        context,
        "SKU",
        requested,
        _outcome(records=[{"sku_id": "item0"}], failed=requested[:5]),
    )
    assert "stay outstanding" in str(context.log.warning.call_args.args)


def test_completeness_is_silent_when_nothing_is_missing() -> None:
    context = MagicMock()
    _detail_common.verify_detail_completeness(
        context, "SKU", ["a", "b"], _outcome(records=[{"sku_id": "a"}])
    )
    context.log.warning.assert_not_called()


def test_completeness_keeps_a_thin_but_real_result() -> None:
    """A short run is progress, not a failure, because the load merges.

    Under the old INSERT OVERWRITE this had to be refused: a thin download
    replaced the whole table. Merging on the item id means an item that was
    not fetched keeps the row it already had, so failing here would throw
    away good work and leave the table staler than accepting it.
    """

    context = MagicMock()
    requested = [f"item{n}" for n in range(100)]
    _detail_common.verify_detail_completeness(
        context,
        "Video",
        requested,
        _outcome(records=[{"video_id": "x"}], failed=requested[:40]),
    )
    assert "stay outstanding" in str(context.log.warning.call_args.args)


def test_completeness_rejects_a_run_that_made_no_progress() -> None:
    """Retrieving nothing at all points at the API, not at the items."""

    context = MagicMock()
    requested = ["a", "b"]
    with pytest.raises(TikTokAPIError) as exc_info:
        _detail_common.verify_detail_completeness(
            context, "SKU", requested, _outcome(skipped=requested)
        )
    assert "no progress" in str(exc_info.value)


def test_no_progress_separates_skips_from_failures() -> None:
    """A run of pure skips is not an API incident.

    Skippable codes come back on a 200: the endpoint answered and said the
    item is outside the window or gone. Blaming the credentials there sends
    whoever reads this looking in the wrong place.
    """

    context = MagicMock()
    requested = ["a", "b", "c"]
    with pytest.raises(TikTokAPIError) as exc_info:
        _detail_common.verify_detail_completeness(
            context, "SKU", requested, _outcome(skipped=requested)
        )
    message = str(exc_info.value)
    assert "3 were skipped" in message
    assert "0 failed" in message


def test_outstanding_counts_items_the_stop_never_reached() -> None:
    """Failures alone understate what the next run owes.

    An early stop leaves most of the batch untouched, and those items are
    neither fetched nor failed. Reporting only the failures would suggest a
    run got far further than it did.
    """

    context = MagicMock()
    requested = [f"item{n}" for n in range(100)]
    _detail_common.verify_detail_completeness(
        context,
        "Video",
        requested,
        _outcome(records=[{"video_id": "x"}], failed=requested[:5]),
    )
    args = context.log.warning.call_args.args
    assert 99 in args  # outstanding: everything but the single record
    assert 94 in args  # of which never attempted at all


def test_completeness_accepts_a_shop_with_no_items() -> None:
    """A brand-new shop with no videos is not a failure."""

    context = MagicMock()
    _detail_common.verify_detail_completeness(context, "Video", [], _outcome())


# -- concurrent fetch_for_range ---------------------------------------------

_CONCURRENT_FETCHER = DetailFetcher(
    path_template="/analytics/202509/shop_skus/{item_id}/performance",
    id_field="sku_id",
    label="SKU",
    max_workers=3,
)


def _response_for(item_id: str, responses: dict) -> MagicMock:
    return responses[item_id]


@patch(f"{_MODULE}._signed_get")
def test_concurrent_fetch_preserves_input_order(mock_get) -> None:
    """Results follow ``item_ids`` regardless of completion order.

    Production runs this path (``max_workers`` above 1); downstream files
    are written straight from the returned list, so order must not depend
    on which worker finishes first.
    """

    ok = {
        item: MagicMock(
            status_code=200,
            headers={},
            json=lambda item=item: {"code": 0, "data": {"who": item}},
        )
        for item in ("a", "b", "c", "d")
    }
    mock_get.side_effect = lambda auth, uri, path, params: _response_for(
        path.split("/")[-2], ok
    )

    outcome = _CONCURRENT_FETCHER.fetch_for_range(
        MagicMock(), _AUTH, ["a", "b", "c", "d"], _DATE_RANGE
    )

    assert [r["sku_id"] for r in outcome.records] == ["a", "b", "c", "d"]
    assert [r["who"] for r in outcome.records] == ["a", "b", "c", "d"]
    assert outcome.skipped == []
    assert outcome.failed == []


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_concurrent_fetch_records_timeout_and_skip_separately(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """In the pool, a timed-out item is a failure and an absent one a skip."""

    responses = {
        "b": MagicMock(
            status_code=504,
            headers={},
            text='{"code":36009007}',
            json=lambda: {"code": 36009007},
        ),
        "c": MagicMock(
            status_code=200,
            headers={},
            json=lambda: {"code": 28001007, "message": "gone"},
        ),
    }
    ok = MagicMock(
        status_code=200, headers={}, json=lambda: {"code": 0, "data": {}}
    )
    items = ["b", "c"] + [f"ok{n}" for n in range(18)]
    mock_get.side_effect = lambda auth, uri, path, params: responses.get(
        path.split("/")[-2], ok
    )

    outcome = _CONCURRENT_FETCHER.fetch_for_range(
        MagicMock(), _AUTH, items, _DATE_RANGE
    )

    assert outcome.failed == ["b"]
    assert outcome.skipped == ["c"]
    assert len(outcome.records) == 18


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_a_run_of_throttles_stops_long_before_the_share_would(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """An exhausted quota is caught by the streak, not by the share.

    The share is the wrong instrument for it: on a batch this size it
    tolerates twenty failures, and each throttled one costs a full retry
    budget of minute-long waits against the shared quota, so waiting for it
    would burn the night.
    """

    throttled = MagicMock(
        status_code=429, headers={}, text="Rate limited", json=dict
    )
    mock_get.side_effect = lambda *_args, **_kwargs: throttled
    items = [f"item{n}" for n in range(200)]

    outcome = _FETCHER.fetch_for_range(MagicMock(), _AUTH, items, _DATE_RANGE)

    streak = tiktok_constants.DETAIL_MAX_CONSECUTIVE_THROTTLES
    share = int(len(items) * tiktok_constants.DETAIL_MAX_MISSING_RATIO)
    assert len(outcome.failed) == streak
    # The share on its own would have let this run on five times as long.
    assert streak < share
    assert mock_get.call_count == streak * _THROTTLED_ATTEMPTS


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_scattered_bad_items_do_not_trip_the_streak(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """Items that are individually odd must not stop a healthy run.

    They never update their ``_loaded_at``, so they sort to the front of the
    backlog every night. Were a few of them enough to stop the run, they
    would block the work queued behind them indefinitely -- see
    ``test_persistent_item_timeouts_do_not_deadlock_the_backlog``.
    """

    throttled = MagicMock(
        status_code=429, headers={}, text="Rate limited", json=dict
    )
    ok = MagicMock(
        status_code=200, headers={}, json=lambda: {"code": 0, "data": {}}
    )
    items: list[str] = []
    for n in range(5):
        items.extend([f"before{n}", f"bad{n}", f"after{n}"])
    items.extend(f"rest{n}" for n in range(185))
    mock_get.side_effect = lambda auth, uri, path, params: (
        throttled if path.split("/")[-2].startswith("bad") else ok
    )

    outcome = _FETCHER.fetch_for_range(MagicMock(), _AUTH, items, _DATE_RANGE)

    assert outcome.failed == [f"bad{n}" for n in range(5)]
    assert len(outcome.records) == 195
    assert len(outcome.failed) <= int(
        len(items) * tiktok_constants.DETAIL_MAX_MISSING_RATIO
    )


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_persistent_item_timeouts_do_not_deadlock_the_backlog(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """Items that always time out must not hold the queue behind them.

    A timeout earns no detail row, so the item stays in the never-fetched
    tier, which the backlog query orders oldest first. If a streak of them
    stopped the run, the same handful would head every night's selection and
    nothing behind them would ever be fetched -- for as long as their list
    activity stays inside the API horizon. Only throttling counts towards
    the streak for this reason; the share still bounds them.
    """

    timed_out = MagicMock(
        status_code=504,
        headers={},
        text='{"code":36009007}',
        json=lambda: {"code": 36009007},
    )
    ok = MagicMock(
        status_code=200, headers={}, json=lambda: {"code": 0, "data": {}}
    )
    poison = {f"bad{n}" for n in range(10)}
    items = sorted(poison) + [f"ok{n}" for n in range(190)]
    mock_get.side_effect = lambda auth, uri, path, params: (
        timed_out if path.split("/")[-2] in poison else ok
    )

    outcome = _FETCHER.fetch_for_range(MagicMock(), _AUTH, items, _DATE_RANGE)

    assert sorted(outcome.failed) == sorted(poison)
    assert len(outcome.records) == 190


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_a_burst_ending_in_a_5xx_is_still_throttling(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """A throttled item must not fail the asset because its last try was 5xx.

    TikTok delivers a burst to one item as interleaved 429s and 5xx. The
    retry loop already widens the budget once it has seen a 429, then raises
    whichever failure came last -- so classifying on that alone would take
    the asset down mid-burst, the outcome the wider budget exists to avoid.
    """

    throttled = MagicMock(
        status_code=429, headers={}, text="Rate limited", json=dict
    )
    server_error = MagicMock(
        status_code=500, headers={}, text="boom", json=dict
    )
    ok = MagicMock(
        status_code=200, headers={}, json=lambda: {"code": 0, "data": {}}
    )
    # One 429 widens the budget; 5xx then exhaust it, so the terminal error
    # carries no throttling signal of its own.
    burst = [throttled] + [
        server_error
    ] * tiktok_constants.API_ERROR_MAX_RETRIES
    mock_get.side_effect = burst + [ok] * 19

    outcome = _FETCHER.fetch_for_range(
        MagicMock(), _AUTH, [f"item{n}" for n in range(20)], _DATE_RANGE
    )

    assert outcome.failed == ["item0"]
    assert len(outcome.records) == 19


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_throttling_does_not_make_a_hard_failure_survivable(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """A rejected credential stays fatal however much throttling preceded it.

    Carrying the burst onto the terminal error is only safe while it is
    limited to an exhausted retry budget. If any error that followed a 429
    were treated as throttling, a 400 would be recorded as one item dropping
    out and the run would publish as though nothing were wrong.
    """

    throttled = MagicMock(
        status_code=429, headers={}, text="Rate limited", json=dict
    )
    rejected = MagicMock(
        status_code=400, headers={}, text="bad credentials", json=dict
    )
    mock_get.side_effect = [throttled, rejected]

    with pytest.raises(TikTokAPIError):
        _FETCHER.fetch_for_range(
            MagicMock(), _AUTH, ["item0", "item1"], _DATE_RANGE
        )


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_bursts_ending_in_a_5xx_still_trip_the_quota_guard(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """Throttling that ends on a 5xx must still count as throttling.

    Each burst is evidence the shared quota is gone. Were the terminal 5xx
    to reset the streak, a run of them would never trip the guard and would
    keep paying a full retry budget per item until the far larger share was
    exhausted -- the outcome the streak exists to cut short.
    """

    throttled = MagicMock(
        status_code=429, headers={}, text="Rate limited", json=dict
    )
    server_error = MagicMock(
        status_code=500, headers={}, text="boom", json=dict
    )
    # One 429 opens each burst, then 5xx exhaust the widened budget.
    per_item = [throttled] + [
        server_error
    ] * tiktok_constants.API_ERROR_MAX_RETRIES
    items = [f"item{n}" for n in range(200)]
    mock_get.side_effect = per_item * len(items)

    outcome = _FETCHER.fetch_for_range(MagicMock(), _AUTH, items, _DATE_RANGE)

    streak = tiktok_constants.DETAIL_MAX_CONSECUTIVE_THROTTLES
    assert len(outcome.failed) == streak
    assert len(outcome.failed) < int(
        len(items) * tiktok_constants.DETAIL_MAX_MISSING_RATIO
    )
    assert mock_get.call_count == streak * len(per_item)


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_a_small_batch_is_not_stopped_by_its_first_timeout(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """A quiet shop must not be held up by one bad item.

    Ten percent of a three-item batch rounds to zero, so an unfloored budget
    would stop the run on the first failure. The item that failed earns no
    detail row, so it heads the next run too, and the shop would fetch
    nothing for as long as it kept failing. Small batches are the normal
    case once the refresh is incremental.
    """

    timed_out = MagicMock(
        status_code=504,
        headers={},
        text='{"code":36009007}',
        json=lambda: {"code": 36009007},
    )
    ok = MagicMock(
        status_code=200, headers={}, json=lambda: {"code": 0, "data": {}}
    )
    mock_get.side_effect = lambda auth, uri, path, params: (
        timed_out if path.split("/")[-2] == "bad" else ok
    )

    outcome = _FETCHER.fetch_for_range(
        MagicMock(), _AUTH, ["bad", "good1", "good2"], _DATE_RANGE
    )

    assert outcome.failed == ["bad"]
    assert len(outcome.records) == 2


def _release_once_stopped(
    context: MagicMock, release: threading.Event
) -> None:
    """Frees the blocked request only after the run has decided to stop.

    Makes the drain deterministic: without it the in-flight request could
    finish first and be consumed by ``as_completed`` normally, so the test
    would pass without exercising the path it exists to cover.

    The poll waits on an event rather than sleeping. ``_detail_common`` does
    ``import time``, so its ``time`` attribute *is* this module's -- patching
    ``_detail_common.time.sleep`` would silently mock the wait here too, and
    the watcher would spin through its budget and release immediately.
    """

    tick = threading.Event()

    def _watch() -> None:
        for _ in range(500):
            calls = list(context.log.warning.call_args_list)
            if any("stopping early" in str(call) for call in calls):
                break
            tick.wait(0.01)
        release.set()

    threading.Thread(target=_watch, daemon=True).start()


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_concurrent_stop_keeps_work_already_in_flight(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """Stopping early must not discard a response already being waited on.

    The pool is shut down with ``wait=True`` either way, so a request still
    running when the run gives up is paid for regardless; dropping it loses
    a record for nothing.
    """

    release = threading.Event()
    context = MagicMock()
    _release_once_stopped(context, release)
    throttled = MagicMock(
        status_code=429, headers={}, text="Rate limited", json=dict
    )
    ok = MagicMock(
        status_code=200, headers={}, json=lambda: {"code": 0, "data": {}}
    )

    def _respond(
        auth: ApiCredentials, uri: str, path: str, params: dict
    ) -> MagicMock:
        if path.split("/")[-2] == "slow":
            release.wait(timeout=10)
            return ok
        return throttled

    mock_get.side_effect = _respond
    items = ["slow"] + [f"t{n}" for n in range(19)]

    outcome = _CONCURRENT_FETCHER.fetch_for_range(
        context, _AUTH, items, _DATE_RANGE
    )

    assert [record["sku_id"] for record in outcome.records] == ["slow"]


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_draining_a_second_failure_does_not_escape_the_stop(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """The run is already stopping; a drained failure must not re-raise.

    Work still in flight when the guard trips is usually failing for the
    same reason the guard tripped. Consuming it asks the guard again, which
    says stop a second time -- that answer is already known and must not
    escape as an error, or a deliberate early stop would be reported as a
    broken run.
    """

    release = threading.Event()
    context = MagicMock()
    _release_once_stopped(context, release)
    throttled = MagicMock(
        status_code=429, headers={}, text="Rate limited", json=dict
    )

    def _respond(
        auth: ApiCredentials, uri: str, path: str, params: dict
    ) -> MagicMock:
        if path.split("/")[-2] == "slow":
            release.wait(timeout=10)
        return throttled

    mock_get.side_effect = _respond
    items = ["slow"] + [f"t{n}" for n in range(19)]

    outcome = _CONCURRENT_FETCHER.fetch_for_range(
        context, _AUTH, items, _DATE_RANGE
    )

    assert "slow" in outcome.failed
    assert outcome.records == []


@patch(f"{_MODULE}.time.sleep")
@patch(f"{_MODULE}._RATE_LIMITER")
@patch(f"{_MODULE}._signed_get")
def test_concurrent_stop_still_raises_an_in_flight_fatal_error(
    mock_get, mock_limiter, mock_sleep
) -> None:
    """A fatal error in work still running must not vanish with the stop.

    Discarding it would publish a partial run as a success while the real
    fault -- a rejected credential, say -- went unreported.
    """

    release = threading.Event()
    context = MagicMock()
    _release_once_stopped(context, release)
    throttled = MagicMock(
        status_code=429, headers={}, text="Rate limited", json=dict
    )
    fatal = MagicMock(status_code=400, headers={}, text="bad", json=dict)

    def _respond(
        auth: ApiCredentials, uri: str, path: str, params: dict
    ) -> MagicMock:
        if path.split("/")[-2] == "slow":
            release.wait(timeout=10)
            return fatal
        return throttled

    mock_get.side_effect = _respond
    items = ["slow"] + [f"t{n}" for n in range(19)]

    with pytest.raises(TikTokAPIError):
        _CONCURRENT_FETCHER.fetch_for_range(context, _AUTH, items, _DATE_RANGE)


@patch(f"{_MODULE}._signed_get")
def test_concurrent_fetch_raises_on_a_fatal_error(mock_get) -> None:
    """A non-retryable error must abort the pool, not be recorded as a skip."""

    responses = {
        "a": MagicMock(
            status_code=200, headers={}, json=lambda: {"code": 0, "data": {}}
        ),
        "b": MagicMock(status_code=400, headers={}, text="bad", json=dict),
    }
    mock_get.side_effect = lambda auth, uri, path, params: responses[
        path.split("/")[-2]
    ]

    with pytest.raises(TikTokAPIError):
        _CONCURRENT_FETCHER.fetch_for_range(
            MagicMock(), _AUTH, ["a", "b"], _DATE_RANGE
        )
