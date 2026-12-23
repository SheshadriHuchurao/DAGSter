"""Unit tests for the TikTok Shop 202609 shop performance pipeline."""

from __future__ import annotations

import datetime
import json
import pathlib
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop.assets import _shop_performance_download
from sharkninja.tiktok_shop.assets import main as assets
from sharkninja.tiktok_shop.assets import utils

_SPD = "sharkninja.tiktok_shop.assets._shop_performance_download"

# A fixed "today" for the window assertions. The download reads the clock
# itself via ``_daily_window.window_end()``; a test that reads it separately
# disagrees by a day if UTC midnight falls between the two calls, which fails
# intermittently and only ever on the unluckiest run.
_FROZEN_TODAY = datetime.date(2026, 9, 3)
_TA = "sharkninja.tiktok_shop.assets._transactional_assets"
_UTILS = "sharkninja.tiktok_shop.assets.utils"
_SHOP = "us_ninja_kitchen"
_DATASET = "shop_performance_202609"


def _creds() -> utils.ApiCredentials:
    return utils.ApiCredentials("tok", "key", "secret", "cipher")


def _api_error(
    code: int, status_code: int, *, retryable: bool = False
) -> utils.TikTokAPIError:
    return utils.TikTokAPIError(
        f"API Error: {code}",
        metadata=utils._TikTokErrorMetadata(
            status_code=status_code, payload={"code": code}
        ),
        retryable=retryable,
    )


def _payload() -> dict:
    """A response shaped like the live endpoint's, envelope included.

    Mirrors a real 202609 response verified against the live API,
    ``end_date`` included -- it is exclusive, so a single day runs from
    ``start_date`` to the next day: the body carries
    ``performance.intervals``, and each interval splits its metrics into
    ``sales``, ``traffic`` and ``breakdowns``. Keeping the fixture faithful
    matters because the stored column is the body verbatim, so this is what
    downstream staging will actually have to read.

    Note ``sales.gmv`` is flat here. 202405 was flat, 202509 nested it under
    ``gmv.overall``, and 202609 flattened it again -- so a fixture copied
    from the wrong version silently describes a schema no reader will find.
    """

    return {
        "code": 0,
        "message": "Success",
        "request_id": "2026090312000001",
        "data": {
            "latest_available_date": "2026-09-02",
            "performance": {
                "intervals": [
                    {
                        "start_date": "2026-09-01",
                        "end_date": "2026-09-02",
                        "sales": {
                            "gmv": {
                                "amount": "45473.14",
                                "currency": "USD",
                            },
                            "avg_order_value": {
                                "amount": "181.17",
                                "currency": "USD",
                            },
                            "orders_count": 251,
                            "items_sold": 256,
                            "customers_count": 243,
                            "cancellations_and_returns": 7,
                            "video_attributed_gmv": {
                                "amount": "31204.88",
                                "currency": "USD",
                            },
                        },
                        "traffic": {
                            "avg_visitors": 64212,
                            "avg_page_views": 94500,
                            "product_impressions": 812004,
                            "product_clicks": 41288,
                        },
                        "breakdowns": {
                            "shop_tab_and_search": {
                                "search_attributed": {
                                    "amount": "9120.44",
                                    "currency": "USD",
                                }
                            }
                        },
                    },
                    {
                        "start_date": "2026-09-02",
                        "end_date": "2026-09-03",
                        "sales": {
                            "gmv": {
                                "amount": "62585.95",
                                "currency": "USD",
                            },
                            "avg_order_value": {
                                "amount": "187.38",
                                "currency": "USD",
                            },
                            "orders_count": 334,
                            "items_sold": 349,
                            "customers_count": 321,
                            "cancellations_and_returns": 11,
                            "video_attributed_gmv": {
                                "amount": "40119.02",
                                "currency": "USD",
                            },
                        },
                        "traffic": {
                            "avg_visitors": 62798,
                            "avg_page_views": 88120,
                            "product_impressions": 764330,
                            "product_clicks": 39907,
                        },
                        "breakdowns": {
                            "shop_tab_and_search": {
                                "search_attributed": {
                                    "amount": "11044.17",
                                    "currency": "USD",
                                }
                            }
                        },
                    },
                ]
            },
        },
    }


def _gapped_payload() -> dict:
    """A payload whose series skips ``2026-09-03`` and ``2026-09-04``.

    ``_payload()`` covers 2026-09-01 and 2026-09-02; appending 2026-09-05
    leaves a two-day hole in the middle.
    """

    payload = _payload()
    intervals = payload["data"]["performance"]["intervals"]
    gapped = dict(intervals[0])
    gapped["start_date"] = "2026-09-05"
    gapped["end_date"] = "2026-09-06"
    intervals.append(gapped)
    return payload


# ── downloads ─────────────────────────────────────────────────────────────


@patch(f"{_SPD}.utils.fetch_single")
def test_download_uses_one_ranged_request(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The whole window is one signed GET at daily granularity.

    ``granularity=1D`` makes the endpoint answer with one interval per day,
    each carrying its own dates, so walking day by day would multiply the
    request count for no extra data. No page size is sent: the endpoint is
    not paginated and rejects the parameter.
    """

    mock_fetch.return_value = _payload()

    _shop_performance_download.download_shop_performance(
        MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
    )

    assert mock_fetch.call_count == 1
    params = mock_fetch.call_args.kwargs["params"]
    assert params.uri.endswith("/analytics/202609/shop/performance")
    assert params.extra_query["granularity"] == "1D"
    assert params.extra_query["shop_cipher"] == "cipher"
    assert "page_size" not in params.extra_query
    # The 202609 query-parameter list documents no currency parameter, and
    # every amount in the response carries its own currency code.
    assert "currency" not in params.extra_query
    # A body would make this a POST and change the signature base string.
    assert params.is_get is True


@patch(f"{_SPD}.utils.fetch_single")
def test_window_spans_the_lookback_and_ends_yesterday(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """``end_date_lt`` is exclusive, so today is never fetched."""

    mock_fetch.return_value = _payload()
    today = _FROZEN_TODAY

    with patch(f"{_SPD}._daily_window.window_end", return_value=today):
        _shop_performance_download.download_shop_performance(
            MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=30
        )

    q = mock_fetch.call_args.kwargs["params"].extra_query
    assert q["end_date_lt"] == today.isoformat()
    assert (
        q["start_date_ge"] == (today - datetime.timedelta(days=30)).isoformat()
    )


@patch(f"{_SPD}.utils.fetch_single")
def test_each_interval_becomes_one_dated_record(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """One file, one record per day, shaped like a single-day response.

    The stage loads with ``STRIP_OUTER_ARRAY``, so each record becomes one
    row. Keeping the ``performance.intervals`` wrapper means a row is
    identical whether the window was fetched in one request or day by day.
    """

    mock_fetch.return_value = _payload()

    _shop_performance_download.download_shop_performance(
        MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
    )

    written = list(tmp_path.glob("*.json"))
    assert len(written) == 1, "the window is one file, not one file per day"
    records = json.loads(written[0].read_text())
    assert [r["date"] for r in records] == ["2026-09-01", "2026-09-02"]
    first = records[0]
    assert first["latest_available_date"] == "2026-09-02"
    interval = first["performance"]["intervals"][0]
    assert interval["start_date"] == "2026-09-01"
    assert interval["traffic"]["avg_visitors"] == 64212
    assert interval["sales"]["gmv"]["amount"] == "45473.14"
    assert interval["traffic"]["product_impressions"] == 812004
    assert "overall" not in interval["sales"]["gmv"]
    for envelope_field in ("code", "message", "request_id"):
        assert envelope_field not in first


@patch(f"{_SPD}.utils.fetch_single")
def test_a_young_shop_yields_only_the_days_it_has(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The endpoint clamps a wide window to the shop's own history.

    Verified against the live API: a 364-day request for a storefront
    trading 59 days returns 59 intervals and ``code=0``. Asking per-day
    instead would manufacture a zero-filled row for every pre-trading day.
    """

    mock_fetch.return_value = _payload()

    _shop_performance_download.download_shop_performance(
        MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
    )

    records = json.loads(next(tmp_path.glob("*.json")).read_text())
    assert len(records) == 2, "only the served days are written"


@patch(f"{_SPD}.utils.fetch_single")
def test_an_empty_window_fails_rather_than_merging_nothing(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """An empty download would otherwise be an invisible no-op.

    The merge leaves existing rows untouched, so nothing staged means
    nothing merged and a green run that changed nothing. Failing stops a
    failed fetch masquerading as a successful run.
    """

    mock_fetch.return_value = {"code": 0, "data": {"performance": {}}}

    with pytest.raises(RuntimeError, match="no daily intervals"):
        _shop_performance_download.download_shop_performance(
            MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
        )
    assert not list(tmp_path.glob("*.json"))


@patch(f"{_SPD}.utils.fetch_single")
def test_a_rejected_floor_retries_one_day_later(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The endpoint measures its floor in the shop's timezone, not UTC.

    East of UTC the two can disagree by a day around midnight, and the
    endpoint rejects the whole request rather than clamping, so the oldest
    day is dropped and the request retried once.
    """

    mock_fetch.side_effect = [_api_error(28001022, 200), _payload()]
    today = _FROZEN_TODAY

    with patch(f"{_SPD}._daily_window.window_end", return_value=today):
        _shop_performance_download.download_shop_performance(
            MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
        )

    assert mock_fetch.call_count == 2
    starts = [
        c.kwargs["params"].extra_query["start_date_ge"]
        for c in mock_fetch.call_args_list
    ]
    assert starts == [
        (today - datetime.timedelta(days=364)).isoformat(),
        (today - datetime.timedelta(days=363)).isoformat(),
    ]


@patch(f"{_SPD}.utils.fetch_single")
def test_a_twice_rejected_floor_raises(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The retry is a boundary nudge, not an open-ended search."""

    mock_fetch.side_effect = [
        _api_error(28001022, 200),
        _api_error(28001022, 200),
    ]

    with pytest.raises(utils.TikTokAPIError):
        _shop_performance_download.download_shop_performance(
            MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
        )
    assert mock_fetch.call_count == 2


@patch(f"{_SPD}.utils.fetch_single")
def test_download_reraises_other_api_errors(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """Only the date-range code is retried; anything else fails the run."""

    mock_fetch.side_effect = _api_error(105005, 401)

    with pytest.raises(utils.TikTokAPIError):
        _shop_performance_download.download_shop_performance(
            MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
        )
    assert mock_fetch.call_count == 1


@pytest.mark.parametrize(
    "lookback_days",
    [0, -1, tiktok_constants.SHOP_PERFORMANCE_HISTORY_DAYS + 1],
)
def test_download_rejects_unusable_lookbacks(lookback_days, tmp_path) -> None:
    """Zero downloads nothing; beyond the floor rejects the whole request."""

    with pytest.raises(ValueError, match="lookback_days must be between"):
        _shop_performance_download.download_shop_performance(
            MagicMock(),
            _creds(),
            local_dir=str(tmp_path),
            lookback_days=lookback_days,
        )


@patch(f"{_SPD}.utils.fetch_single")
def test_a_repeated_date_is_rejected_at_the_source(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """This is where the shop-day grain is actually enforced.

    The load SQL dedupes by date, so two intervals for one day would have
    an arbitrary winner silently chosen, and the duplicate-key asset check
    runs *after* that dedupe and so cannot see the collision. Failing the
    download is the only place the anomaly is visible.
    """

    payload = _payload()
    intervals = payload["data"]["performance"]["intervals"]
    intervals.append(dict(intervals[0]))

    mock_fetch.return_value = payload

    with pytest.raises(RuntimeError, match="more than one interval"):
        _shop_performance_download.download_shop_performance(
            MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
        )
    assert not list(tmp_path.glob("*.json"))


@patch(f"{_SPD}.utils.fetch_single")
def test_a_multi_day_interval_fails(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """A multi-day interval means ``granularity`` stopped being honoured.

    Without it the endpoint aggregates the whole range into one interval.
    That interval still carries a usable ``start_date``, so the records
    would key and merge cleanly -- writing a multi-day aggregate into a
    single-day row. The merge cannot catch that: it guards against losing
    rows, not against overwriting a correct one with a wrong value.

    ``end_date`` is exclusive, so a legitimate single day spans 1. This
    fixture spans 7.
    """

    payload = _payload()
    payload["data"]["performance"]["intervals"][0]["end_date"] = "2026-09-08"
    mock_fetch.return_value = payload

    with pytest.raises(RuntimeError, match="spanning 7 days"):
        _shop_performance_download.download_shop_performance(
            MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
        )
    assert not list(tmp_path.glob("*.json"))


@patch(f"{_SPD}.utils.fetch_single")
def test_a_non_iso_interval_date_fails(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """A malformed date pair fails naming the dataset, not as a ValueError.

    The span check parses both dates, so this fails before the download is
    written rather than surfacing later as a bare
    ``ValueError: Invalid isoformat string`` with a file already on disk.
    """

    payload = _payload()
    payload["data"]["performance"]["intervals"][0]["end_date"] = "not-a-date"
    mock_fetch.return_value = payload

    with pytest.raises(RuntimeError, match="not an ISO date pair"):
        _shop_performance_download.download_shop_performance(
            MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
        )
    assert not list(tmp_path.glob("*.json"))


@patch(f"{_SPD}.utils.fetch_single")
def test_an_interval_without_a_date_fails(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """``start_date`` is the row key, so a dateless interval is unusable.

    Skipping it would drop a day from the window while the run still
    succeeded, leaving the merge to keep whatever stale row that date had.
    """

    payload = _payload()
    payload["data"]["performance"]["intervals"].append(
        {"end_date": "2026-09-03", "sales": {"orders_count": 7}}
    )
    mock_fetch.return_value = payload

    with pytest.raises(RuntimeError, match="no start_date"):
        _shop_performance_download.download_shop_performance(
            MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
        )
    assert not list(tmp_path.glob("*.json"))


@patch(f"{_SPD}.utils.fetch_single")
def test_a_gap_in_the_middle_does_not_fail_the_run(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """Interior gaps are permanent in some markets, so they cannot raise.

    MX is missing 67 days, FR up to 5 and IT one -- identical dates for
    every shop in a market, so upstream holes rather than shop behaviour.
    Failing here would break those regions' nightly runs forever. The load
    merges, so the days that were served are refreshed and the rest keep
    the rows they already hold: continuing loses nothing.
    """

    mock_fetch.return_value = _gapped_payload()

    _shop_performance_download.download_shop_performance(
        MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
    )

    records = json.loads(next(tmp_path.glob("*.json")).read_text())
    assert [r["date"] for r in records] == [
        "2026-09-01",
        "2026-09-02",
        "2026-09-05",
    ], "every served day is written, gap or not"


@patch(f"{_SPD}.utils.fetch_single")
def test_a_gap_is_warned_about_and_counted_in_metadata(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The gap must stay visible even though it no longer fails the run."""

    mock_fetch.return_value = _gapped_payload()
    context = MagicMock()

    _shop_performance_download.download_shop_performance(
        context, _creds(), local_dir=str(tmp_path), lookback_days=364
    )

    context.add_output_metadata.assert_called_once_with(
        {
            "missing_days": 2,
            "days_served": 3,
            "last_served_day": "2026-09-05",
            "days_behind_latest_available": 0,
        }
    )
    warning = "".join(str(c) for c in context.log.warning.call_args_list)
    assert "2026-09-03..2026-09-04" in warning, "the gap run is named"


@patch(f"{_SPD}.utils.fetch_single")
def test_a_head_that_stops_advancing_is_warned_about(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The one failure this dataset can have while still reporting success.

    A merge absorbs an interior gap on the next run, but days that stop
    arriving keep the rows they already hold -- so a stalled head is
    silent unless it is compared against what the endpoint says it has.
    """

    payload = _gapped_payload()
    payload["data"]["latest_available_date"] = "2026-09-09"
    mock_fetch.return_value = payload
    context = MagicMock()

    _shop_performance_download.download_shop_performance(
        context, _creds(), local_dir=str(tmp_path), lookback_days=364
    )

    assert (
        context.add_output_metadata.call_args.args[0][
            "days_behind_latest_available"
        ]
        == 4
    )
    assert any(
        "day(s) behind" in str(call.args[0])
        for call in context.log.warning.call_args_list
    )


@pytest.mark.parametrize(
    "latest", [None, "", "not-a-date"], ids=["absent", "empty", "malformed"]
)
@patch(f"{_SPD}.utils.fetch_single")
def test_an_unusable_latest_available_date_is_not_a_stall(
    mock_fetch: MagicMock, tmp_path: pathlib.Path, latest: str | None
) -> None:
    """The field is advisory, so it must never fail or warn on its own.

    It is not always returned, and it arrives as free-form text from the
    API. Inferring a stall from a missing value would warn on healthy
    runs, and letting a malformed one raise would fail the load over a
    field nothing else reads.
    """

    payload = _payload()
    payload["data"]["latest_available_date"] = latest
    mock_fetch.return_value = payload
    context = MagicMock()

    _shop_performance_download.download_shop_performance(
        context, _creds(), local_dir=str(tmp_path), lookback_days=364
    )

    assert (
        context.add_output_metadata.call_args.args[0][
            "days_behind_latest_available"
        ]
        == 0
    )
    context.log.warning.assert_not_called()


def test_missing_days_ignores_the_window_edges() -> None:
    """Only interior holes count as missing.

    A young storefront is clamped server-side, so its absent days are a
    leading prefix, and ``latest_available_date`` lags, so yesterday can be
    absent. Neither is a gap in what the endpoint served.
    """

    records = [
        {"date": "2026-09-02"},
        {"date": "2026-09-03"},
        {"date": "2026-09-06"},
    ]

    missing = _shop_performance_download._missing_days(records)

    assert [d.isoformat() for d in missing] == ["2026-09-04", "2026-09-05"]
    assert not _shop_performance_download._missing_days(
        [{"date": "2026-09-02"}]
    ), "a single served day has no interior gap"


def test_gaps_are_described_as_runs() -> None:
    """Consecutive missing dates collapse, so a 64-day hole reads as one."""

    def days(*iso: str) -> list[datetime.date]:
        return [datetime.date.fromisoformat(d) for d in iso]

    assert (
        _shop_performance_download._describe_gaps(days("2026-03-24"))
        == "2026-03-24 (1 day)"
    )
    assert (
        _shop_performance_download._describe_gaps(
            days("2026-03-24", "2026-03-25", "2026-03-28")
        )
        == "2026-03-24..2026-03-25 (2 days), 2026-03-28 (1 day)"
    )


@patch(f"{_SPD}.utils.fetch_single")
def test_a_missing_trailing_day_is_tolerated(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The endpoint can legitimately be a day behind on yesterday.

    ``latest_available_date`` lags reality, so failing here would turn
    ordinary lateness into a broken nightly run. The next run's window
    covers the day anyway, and the merge fills it in then.
    """

    mock_fetch.return_value = _payload()
    context = MagicMock()

    _shop_performance_download.download_shop_performance(
        context, _creds(), local_dir=str(tmp_path), lookback_days=364
    )

    records = json.loads(next(tmp_path.glob("*.json")).read_text())
    assert len(records) == 2, "a short but contiguous run is accepted"
    # Without this the metadata call could move inside ``if missing:``
    # and every test would still pass, silently dropping it for the
    # healthy runs that are the overwhelming majority.
    context.add_output_metadata.assert_called_once_with(
        {
            "missing_days": 0,
            "days_served": 2,
            "last_served_day": "2026-09-02",
            "days_behind_latest_available": 0,
        }
    )
    context.log.warning.assert_not_called()


@patch(f"{_SPD}.utils.fetch_single")
def test_download_clears_stale_files_first(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The S3 upload mirrors this directory, so windows must not mix."""

    mock_fetch.return_value = _payload()
    stale = tmp_path / "shop_performance_202609_2020-01-01.json"
    stale.write_text("[]")

    _shop_performance_download.download_shop_performance(
        MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=364
    )

    assert not stale.exists()


# ── fetch_single retries ──────────────────────────────────────────────────


@patch(f"{_UTILS}.time.sleep")
@patch(f"{_UTILS}._fetch_page")
def test_fetch_single_sends_no_page_size(mock_page, _mock_sleep) -> None:
    """A falsy page size omits the parameter the endpoint would reject."""

    mock_page.return_value = {"code": 0}
    params = utils.DownloadParams(
        uri="https://example.test/x", file_prefix="x", extra_query={}
    )

    utils.fetch_single(MagicMock(), auth=_creds(), params=params)

    assert mock_page.call_args.args[3] == 0


@patch(f"{_UTILS}._BULK_RATE_LIMITER.apply_backoff")
@patch(f"{_UTILS}.time.sleep")
@patch(f"{_UTILS}._fetch_page")
def test_fetch_single_retries_a_retryable_error(
    mock_page, mock_sleep, _mock_backoff
) -> None:
    """One blip must not cost a sweep every day it already fetched.

    ``apply_backoff`` is patched because the limiter is process-global: a
    real call leaves a cooldown deadline behind that a later test using the
    real limiter would wait out, which makes failures depend on collection
    order. The routing itself is asserted in its own test below.
    """

    mock_page.side_effect = [
        _api_error(36009002, 500, retryable=True),
        {"code": 0, "data": {"ok": True}},
    ]
    params = utils.DownloadParams(
        uri="https://example.test/x", file_prefix="x", extra_query={}
    )

    payload = utils.fetch_single(MagicMock(), auth=_creds(), params=params)

    assert payload == {"code": 0, "data": {"ok": True}}
    assert mock_page.call_count == 2
    mock_sleep.assert_called_once()


@patch(f"{_UTILS}.time.sleep")
@patch(f"{_UTILS}._fetch_page")
def test_a_throttled_single_fetch_backs_off_the_bulk_limiter(
    mock_page, mock_sleep
) -> None:
    """The cooldown lands on the limiter that paces the request.

    ``_fetch_page`` waits on the bulk limiter, so a non-paginated fetch is
    bulk traffic. Penalising the detail limiter instead would leave this
    endpoint unpaced while stalling the video and SKU detail fetchers for an
    error they had no part in -- and the detail limiter is the one under real
    pressure, so the mistake would be invisible until it mattered.
    """

    mock_page.side_effect = [
        _api_error(36009002, 429, retryable=True),
        {"code": 0, "data": {"ok": True}},
    ]
    params = utils.DownloadParams(
        uri="https://example.test/x", file_prefix="x", extra_query={}
    )

    with patch.object(
        utils._BULK_RATE_LIMITER, "apply_backoff"
    ) as bulk, patch.object(utils._RATE_LIMITER, "apply_backoff") as detail:
        utils.fetch_single(MagicMock(), auth=_creds(), params=params)

    bulk.assert_called_once()
    detail.assert_not_called()
    assert bulk.call_args.args[0] > 0
    mock_sleep.assert_called_once()


@patch(f"{_UTILS}.time.sleep")
@patch(f"{_UTILS}._fetch_page")
def test_fetch_single_raises_a_non_retryable_error_at_once(
    mock_page, mock_sleep
) -> None:
    """The out-of-range code must reach the caller to be classified."""

    mock_page.side_effect = _api_error(28001022, 200)
    params = utils.DownloadParams(
        uri="https://example.test/x", file_prefix="x", extra_query={}
    )

    with pytest.raises(utils.TikTokAPIError):
        utils.fetch_single(MagicMock(), auth=_creds(), params=params)

    assert mock_page.call_count == 1
    mock_sleep.assert_not_called()


@patch(f"{_UTILS}._BULK_RATE_LIMITER.apply_backoff")
@patch(f"{_UTILS}.time.sleep")
@patch(f"{_UTILS}._fetch_page")
def test_fetch_single_gives_up_after_the_failure_budget(
    mock_page, _mock_sleep, _mock_backoff
) -> None:
    """Retrying forever would hang the run instead of failing it."""

    mock_page.side_effect = _api_error(36009002, 500, retryable=True)
    params = utils.DownloadParams(
        uri="https://example.test/x", file_prefix="x", extra_query={}
    )

    with pytest.raises(utils.TikTokAPIError):
        utils.fetch_single(MagicMock(), auth=_creds(), params=params)

    assert mock_page.call_count == (tiktok_constants.API_ERROR_MAX_RETRIES + 1)


# ── assets ────────────────────────────────────────────────────────────────


def _pipeline() -> Any:
    return assets.SHOP_BUILDS[_SHOP].pipelines[_DATASET]


def test_files_asset_sweeps_the_full_history_window() -> None:
    """Every run requests the endpoint's whole window, not an increment.

    The sweep refreshes every day the API can still restate, while the
    merge preserves the older days it can no longer reach.
    """

    with patch(
        f"{_TA}._shop_performance_download.download_shop_performance"
    ) as mock_download:
        with patch(f"{_TA}.EnvVar") as mock_envvar:
            mock_envvar.return_value.get_value.return_value = "val"
            mock_download.return_value = pathlib.Path("/tmp")
            compute_fn: Any = (
                _pipeline().files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
            )
            result = compute_fn(cast(Any, MagicMock()), "tok")

    assert result == pathlib.Path("/tmp")
    assert mock_download.call_args.kwargs["lookback_days"] == (
        tiktok_constants.SHOP_PERFORMANCE_HISTORY_DAYS
    )
    assert mock_download.call_args.kwargs["local_dir"] == (
        tiktok_constants.NINJA_KITCHEN.tables[_DATASET].local_dir
    )


def test_the_files_asset_signs_with_the_cx_app_not_the_original() -> None:
    """The two apps are separate registrations with separate secrets.

    Signing this dataset with the original app's credentials is rejected by
    TikTok -- a token is only valid for the app that issued it -- so the
    wrong ``env`` here is a prod outage, not a warning. Nothing else in the
    suite fails if the selection is dropped, and the same will be true of
    every customer-service endpoint that joins ``CX_DATASETS``.
    """

    with patch(f"{_TA}._shop_performance_download.download_shop_performance"):
        with patch(f"{_TA}.EnvVar") as mock_envvar:
            mock_envvar.return_value.get_value.return_value = "val"
            compute_fn: Any = (
                _pipeline().files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
            )
            compute_fn(cast(Any, MagicMock()), "tok")

    requested = {call.args[0] for call in mock_envvar.call_args_list}
    cx = tiktok_constants.NINJA_KITCHEN.env_cx
    assert requested == {cx.app_key, cx.app_secret, cx.shop_cipher}


@patch(f"{_TA}._snowflake_ops.SnowflakeOps")
def test_stage_and_table_asset(mock_sf_cls) -> None:
    """The stage and table are created before anything is loaded into them.

    The asset returns the pair of names the load step then works against,
    so a mismatch here would send the merge at the wrong table.
    """

    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()
    compute_fn: Any = (
        _pipeline().stage_and_table.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )

    result = compute_fn(  # type: ignore[call-arg]
        cast(Any, MagicMock()), "prefix", snowflake, MagicMock()
    )

    table = tiktok_constants.NINJA_KITCHEN.tables[_DATASET]
    assert result == (table.stage, table.table)
    mock_sf_cls.return_value.create_table.assert_called_once_with(
        table.table, "shop_performance_cx_data"
    )


@patch(f"{_TA}._snowflake_ops.SnowflakeOps")
def test_load_merges_on_the_date_and_never_overwrites(mock_sf_cls) -> None:
    """A rebuild would delete every day older than the endpoint's window.

    One request reaches every day the *endpoint* holds, but the table
    outlives that window: an ``INSERT OVERWRITE`` would drop everything
    older than 364 days on every run once the table is a year old. This is
    the same reason the funnel datasets merge.
    """

    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()
    mock_sf = mock_sf_cls.return_value
    mock_sf.count_duplicates.return_value = 0
    mock_sf.row_count.return_value = 365
    compute_fn: Any = (
        _pipeline().load.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )

    result = compute_fn(cast(Any, MagicMock()), snowflake)

    table = tiktok_constants.NINJA_KITCHEN.tables[_DATASET]
    mock_sf.merge_into_table.assert_called_once_with(
        table.table,
        table.stage,
        column_name="shop_performance_cx_data",
        unique_key="date",
    )
    # An overwrite is what this dataset must never do.
    mock_sf.atomic_copy_into_table.assert_not_called()
    assert result.metadata == {"row_count": 365}
    check = result.check_results[0]
    assert check.check_name == f"no_duplicate_{_DATASET}_days"
    assert check.passed is True


@patch(f"{_TA}._snowflake_ops.SnowflakeOps")
def test_load_reports_its_duplicate_check_as_a_backstop(mock_sf_cls) -> None:
    """The check surfaces a duplicate date; it does not prevent one.

    The load SQL dedupes by the same key before this count runs, so on a
    healthy pipeline it is zero by construction. The grain is enforced in
    the download instead -- see
    ``test_a_repeated_date_is_rejected_at_the_source`` -- and this asserts
    only that a non-zero count is surfaced rather than swallowed.
    """

    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()
    mock_sf_cls.return_value.count_duplicates.return_value = 2
    mock_sf_cls.return_value.row_count.return_value = 367
    compute_fn: Any = (
        _pipeline().load.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )

    result = compute_fn(cast(Any, MagicMock()), snowflake)

    check = result.check_results[0]
    assert check.passed is False
    # AssetCheckResult coerces metadata into Dagster's wrapper types.
    assert check.metadata["duplicate_count"].value == 2


# ── footprint ─────────────────────────────────────────────────────────────


def test_every_shop_ingests_shop_performance() -> None:
    """Every storefront, every region -- the one dataset all of them carry.

    Authorisation was measured shop by shop before widening: each holds
    ``data.shop_analytics.public.read``, returns the same interval shape and
    reports its own currency. Every storefront carries the one footprint, so
    a shop missing this dataset is always a mistake rather than a deliberate
    narrowing.
    """

    not_ingesting = {
        f"{shop.region}_{shop.brand}"
        for shop in tiktok_constants.SHOPS
        if _DATASET not in shop.datasets
    }
    assert not_ingesting == set()


def test_no_shop_carries_a_bespoke_footprint() -> None:
    """Every storefront takes the same footprint, with no one-off.

    Guards against a narrower footprint drifting in unnoticed. An earlier
    revision allowed a second shape for markets believed to hold only the CX
    app; GDPM-11071 showed they hold both, so one shape is the rule again and
    a per-shop ``datasets`` override is now always a mistake.
    """

    footprints = {shop.datasets for shop in tiktok_constants.SHOPS}
    assert footprints == {tiktok_constants.CORE_DATASETS}


def test_every_shop_derives_the_table_config() -> None:
    """Widening a shop must stay a one-line footprint change."""

    for shop in tiktok_constants.SHOPS:
        assert _DATASET in shop.tables


def test_the_table_and_stage_carry_the_cx_suffix() -> None:
    """The table name is a contract: dbt sources will be written against it.

    A CX dataset's table ends in ``_CX`` and carries **no API version**. The
    version only ever existed to avoid colliding with the retired
    ``SHOP_PERFORMANCE`` table, which ``_CX`` already does, and leaving it out
    means the next endpoint version lands in the same table rather than
    forcing a migration of every model reading it.

    A D2C dataset takes no suffix and keeps its name unchanged, which is what
    keeps this from being a blanket rename.
    """

    for shop in tiktok_constants.SHOPS:
        table = shop.tables[_DATASET]
        assert table.table.endswith(".SHOP_PERFORMANCE_CX"), table.table
        assert "202609" not in table.table, table.table
        assert table.stage == f"{table.table}_STAGE", table.stage
        orders = shop.tables["orders"]
        assert orders.table.endswith(".ORDERS"), orders.table
        assert orders.stage == f"{orders.table}_STAGE", orders.stage

    # The S3 prefix keeps the dataset's own name, version and all: it is
    # internal to ingestion, and the version is what identifies the payload
    # shape sitting in the bucket.
    prefix = tiktok_constants.SHOPS[0].tables[_DATASET].s3_prefix
    assert prefix.endswith("shop_performance_202609"), prefix


def test_the_retired_dataset_name_is_not_reused() -> None:
    """The 202405 table holds an incompatible shape and frozen dbt readers."""

    for shop in tiktok_constants.SHOPS:
        assert "shop_performance" not in shop.datasets
        assert "shop_performance" not in shop.tables
