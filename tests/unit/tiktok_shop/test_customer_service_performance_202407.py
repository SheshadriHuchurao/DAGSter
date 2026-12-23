"""Unit tests for the TikTok Shop 202407 customer service performance download."""

from __future__ import annotations

import datetime
import json
import pathlib
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop.assets import (
    _customer_service_performance_download as download_module,
)
from sharkninja.tiktok_shop.assets import main as assets
from sharkninja.tiktok_shop.assets import (
    utils,
)

_CSD = "sharkninja.tiktok_shop.assets._customer_service_performance_download"

# A fixed "today" for the window assertions. The download reads the clock
# itself via ``_daily_window.window_end()``; a test that reads it separately
# disagrees by a day if UTC midnight falls between the two calls, which fails
# intermittently and only ever on the unluckiest run.
_FROZEN_TODAY = datetime.date(2026, 9, 30)

_INVALID_TIME_RANGE = 45101001
_TA = "sharkninja.tiktok_shop.assets._transactional_assets"
_CSA = "sharkninja.tiktok_shop.assets._customer_service_assets"
_SHOP = "us_ninja_kitchen"
_DATASET = "customer_service_performance_202407"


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


def _payload(sessions: int = 38) -> dict:
    """One day's response, in the shape the live endpoint returns.

    Seven metrics and **no date** -- the absence is the point, since it is
    what forces the download to stamp the day it asked for.
    """

    return {
        "code": 0,
        "data": {
            "performance": {
                "support_session_count": sessions,
                "cs_guided_gmv": "316",
                "response_percentage": "100",
                "response_time_mins": "625",
                "satisfaction_percentage": "60",
                "conversion_rate": "8.70",
                "currency": "GBP",
            }
        },
    }


def _no_activity_payload() -> dict:
    """A day the shop had no support activity.

    Measured against a storefront younger than the window: the endpoint
    answers ``code=0`` and omits ``performance`` entirely rather than
    returning a zeroed object.
    """

    return {"code": 0, "data": {}}


def _download(
    tmp_path: pathlib.Path,
    *,
    lookback_days: int = 3,
    context: Any | None = None,
) -> Any:
    """The context a frozen-clock download reported through.

    The return is the context rather than the path, because every caller
    asserts on what the asset reported.
    """

    context = context or MagicMock()
    with patch(f"{_CSD}._daily_window.window_end", return_value=_FROZEN_TODAY):
        download_module.download_customer_service_performance(
            context,
            _creds(),
            local_dir=str(tmp_path),
            lookback_days=lookback_days,
        )
    return context


def _written(tmp_path: pathlib.Path) -> list[dict]:
    return json.loads(next(tmp_path.glob("*.json")).read_text())


# ── one request per day ───────────────────────────────────────────────────


@patch(f"{_CSD}.utils.fetch_single")
def test_each_day_is_requested_on_its_own(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The endpoint has no granularity parameter, so a range loses the grain.

    Asking for three days in one request returns one aggregate -- counts
    summed, rates averaged -- and the per-day numbers are then unrecoverable.
    This is the regression that would still look green while silently
    destroying the whole point of the dataset.
    """

    mock_fetch.return_value = _payload()

    _download(tmp_path, lookback_days=3)

    assert mock_fetch.call_count == 3
    for call in mock_fetch.call_args_list:
        query = call.kwargs["params"].extra_query
        start = datetime.date.fromisoformat(query["support_date_ge"])
        end = datetime.date.fromisoformat(query["support_date_lt"])
        assert (end - start).days == 1, "a request must span exactly one day"


@patch(f"{_CSD}.utils.fetch_single")
def test_the_window_ends_yesterday_and_runs_oldest_first(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """``window_end`` is exclusive, so today -- which has no data -- is never
    asked for."""

    mock_fetch.return_value = _payload()

    _download(tmp_path, lookback_days=3)

    asked = [
        call.kwargs["params"].extra_query["support_date_ge"]
        for call in mock_fetch.call_args_list
    ]
    assert asked == ["2026-09-27", "2026-09-28", "2026-09-29"]


@patch(f"{_CSD}.utils.fetch_single")
def test_the_full_window_is_swept_when_asked_for(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """Asked for the full width, it issues one request per day of it.

    The sweep is what removes the need for a separate backfill and makes a
    missed night self-healing. This pins the download's half -- that the
    wiring actually passes the full width is pinned where the asset is
    built, since ``lookback_days`` is required here and has no default.
    """

    mock_fetch.return_value = _payload()

    _download(
        tmp_path,
        lookback_days=tiktok_constants.CUSTOMER_SERVICE_HISTORY_DAYS,
    )

    assert (
        mock_fetch.call_count == tiktok_constants.CUSTOMER_SERVICE_HISTORY_DAYS
    )


# ── the stamped date ──────────────────────────────────────────────────────


@patch(f"{_CSD}.utils.fetch_single")
def test_every_record_is_stamped_with_the_day_it_was_asked_for(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The payload carries no date, so without this there is no merge key.

    Measured before building: seven single-day requests summed to exactly the
    session count of one seven-day request, so the days tile the range and
    the requested day is the right thing to stamp.
    """

    mock_fetch.return_value = _payload()

    _download(tmp_path, lookback_days=3)

    records = _written(tmp_path)
    assert [record["support_date"] for record in records] == [
        "2026-09-27",
        "2026-09-28",
        "2026-09-29",
    ]


@patch(f"{_CSD}.utils.fetch_single")
def test_the_stamp_does_not_overwrite_a_metric(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The metrics must survive the stamp untouched."""

    mock_fetch.return_value = _payload(sessions=41)

    _download(tmp_path, lookback_days=1)

    record = _written(tmp_path)[0]
    assert record["support_session_count"] == 41
    assert record["currency"] == "GBP"
    assert record["support_date"] == "2026-09-29"


# ── days with no data ─────────────────────────────────────────────────────


@patch(f"{_CSD}.utils.fetch_single")
def test_a_day_without_activity_is_counted_and_not_stored(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """A storefront younger than the window has nothing before it launched.

    The endpoint omits ``performance`` rather than zeroing it, so an absent
    day is genuinely absent rather than a quiet one. Storing an empty row
    would make "no data" indistinguishable from "zero sessions".
    """

    mock_fetch.side_effect = [
        _no_activity_payload(),
        _no_activity_payload(),
        _payload(),
    ]

    context = _download(tmp_path, lookback_days=3)

    records = _written(tmp_path)
    assert len(records) == 1
    assert records[0]["support_date"] == "2026-09-29"
    metadata = context.add_output_metadata.call_args.args[0]
    assert metadata["days_absent"] == 2
    assert metadata["days_served"] == 1
    assert metadata["days_skipped"] == 0


@patch(f"{_CSD}.utils.fetch_single")
def test_a_missing_metric_is_never_defaulted(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """``satisfaction_percentage`` was absent on five of twelve shops sampled.

    Its denominator is rated sessions only, so filling a zero would assert
    that nobody was satisfied rather than that nobody rated.
    """

    payload = _payload()
    del payload["data"]["performance"]["satisfaction_percentage"]
    mock_fetch.return_value = payload

    _download(tmp_path, lookback_days=1)

    record = _written(tmp_path)[0]
    assert "satisfaction_percentage" not in record
    assert record["support_session_count"] == 38


@patch(f"{_CSD}.utils.fetch_single")
def test_a_window_with_no_activity_at_all_writes_an_empty_array(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """Four of thirty storefronts answer this way every night.

    Every day answered, every one of them with no ``performance`` object,
    is the endpoint's definitive "this shop had no support activity" -- not
    a failed sweep. Failing here alerted nightly and forever on shops where
    nothing was wrong. The empty array keeps the S3, stage and merge assets
    running end to end: the stage loads zero rows and the merge matches
    nothing, so the table is left as it was. ``days_absent`` is what keeps
    the no-op visible instead.
    """

    mock_fetch.return_value = _no_activity_payload()

    context = _download(tmp_path, lookback_days=3)

    assert _written(tmp_path) == []
    metadata = context.add_output_metadata.call_args.args[0]
    assert metadata["days_absent"] == 3
    assert metadata["days_served"] == 0
    assert metadata["days_skipped"] == 0
    assert metadata["last_served_day"] is None
    assert context.log.warning.called, "an empty window must be announced"


@patch(f"{_CSD}.utils.fetch_single")
def test_a_quiet_window_survives_a_day_rolling_out_of_range(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The boundary day costs a quiet shop no more than it costs a busy one.

    The oldest day of the window sits one day inside the measured floor, so
    a floor that moves takes it. On a shop with activity that is a warning;
    requiring *every* day to be absent before accepting an empty window made
    the same day fatal on a shop without any, which is exactly the nightly
    alert the empty array exists to avoid.
    """

    mock_fetch.side_effect = [
        _api_error(_INVALID_TIME_RANGE, 400),
        _no_activity_payload(),
        _no_activity_payload(),
    ]

    context = _download(tmp_path, lookback_days=3)

    assert _written(tmp_path) == []
    metadata = context.add_output_metadata.call_args.args[0]
    assert metadata["days_absent"] == 2
    assert metadata["days_skipped"] == 1
    assert metadata["days_served"] == 0


@patch(f"{_CSD}.utils.fetch_single")
def test_a_window_the_endpoint_answered_no_part_of_fails(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """Not one day answered is an absence of an answer, not an answer.

    A day refused as out of range says nothing about whether the shop had
    activity on it. With every day refused the window was never seen at all,
    so writing the empty array would merge nothing and still report success.
    """

    mock_fetch.side_effect = [_api_error(_INVALID_TIME_RANGE, 400)] * 3

    with pytest.raises(RuntimeError, match="not one was served"):
        _download(tmp_path, lookback_days=3)
    assert not list(tmp_path.glob("*.json"))


# ── the history floor ─────────────────────────────────────────────────────


@patch(f"{_CSD}.utils.fetch_single")
def test_a_day_outside_the_history_window_is_skipped(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The floor rolls, so the oldest day can fall outside it between runs.

    Losing one end of the window is not worth failing the rest of it, so the
    day is skipped -- but counted separately from an absent day, because a
    moving floor is worth noticing while a quiet day is not.
    """

    mock_fetch.side_effect = [
        _api_error(_INVALID_TIME_RANGE, 400),
        _payload(),
        _payload(),
    ]

    context = _download(tmp_path, lookback_days=3)

    assert len(_written(tmp_path)) == 2
    metadata = context.add_output_metadata.call_args.args[0]
    assert metadata["days_skipped"] == 1
    assert metadata["days_absent"] == 0
    assert context.log.warning.called


@patch(f"{_CSD}.utils.fetch_single")
def test_any_other_api_error_fails_the_run(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """Only the out-of-range code is a property of the day being asked for.

    Everything else is a fault, and swallowing it would turn a broken shop
    into a quietly short table.
    """

    mock_fetch.side_effect = [_payload(), _api_error(105005, 401)]

    with pytest.raises(utils.TikTokAPIError):
        _download(tmp_path, lookback_days=3)


@pytest.mark.parametrize("lookback_days", [0, -1, 88, 999])
def test_the_lookback_is_validated_before_any_request(
    lookback_days: int, tmp_path: pathlib.Path
) -> None:
    """88 is past the measured floor, and a request per day makes an
    unchecked lookback expensive to discover late."""

    with patch(f"{_CSD}.utils.fetch_single") as mock_fetch:
        with pytest.raises(ValueError):
            download_module.download_customer_service_performance(
                MagicMock(),
                _creds(),
                local_dir=str(tmp_path),
                lookback_days=lookback_days,
            )
    mock_fetch.assert_not_called()


def test_the_history_constant_sits_inside_the_measured_floor() -> None:
    """Measured 2026-09-30 on four regions: 88 days served, 89 rejected."""

    assert tiktok_constants.CUSTOMER_SERVICE_HISTORY_DAYS == 87


# ── output ────────────────────────────────────────────────────────────────


@patch(f"{_CSD}.utils.fetch_single")
def test_one_file_holds_every_day(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """The stage loads with STRIP_OUTER_ARRAY, so one array element becomes
    one row -- the shop-day grain the merge key relies on."""

    mock_fetch.return_value = _payload()

    _download(tmp_path, lookback_days=3)

    files = list(tmp_path.glob("*.json"))
    assert len(files) == 1
    assert len(json.loads(files[0].read_text())) == 3


@patch(f"{_CSD}.utils.fetch_single")
def test_stale_files_are_cleared_first(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """A previous run's file would otherwise be uploaded again.

    The count matters as much as the deletion: clearing *after* the write
    would also remove the stale file, but would take this run's output with
    it and leave nothing to upload. One file, and it is this run's.
    """

    stale = tmp_path / "customer_service_performance_202407_old.json"
    tmp_path.mkdir(parents=True, exist_ok=True)
    stale.write_text("[]", encoding="utf-8")
    mock_fetch.return_value = _payload()

    _download(tmp_path, lookback_days=1)

    assert not stale.exists()
    remaining = list(tmp_path.glob("*.json"))
    assert len(remaining) == 1, remaining
    assert _written(tmp_path), "the surviving file is this run's output"


@patch(f"{_CSD}.utils.fetch_single")
def test_the_request_names_the_shop_and_sends_no_granularity(
    mock_fetch: MagicMock, tmp_path: pathlib.Path
) -> None:
    """A granularity parameter is what shop performance uses to get a series.

    This endpoint documents none, and sending one would be cargo-culted from
    the wrong sibling.
    """

    mock_fetch.return_value = _payload()

    _download(tmp_path, lookback_days=1)

    params = mock_fetch.call_args.kwargs["params"]
    assert params.extra_query["shop_cipher"] == "cipher"
    assert "granularity" not in params.extra_query
    assert params.is_get is True
    assert params.uri.endswith("/customer_service/202407/performance")


# ── assets ────────────────────────────────────────────────────────────────


def _pipeline() -> Any:
    return assets.SHOP_BUILDS[_SHOP].pipelines[_DATASET]


def test_the_files_asset_sweeps_the_full_window() -> None:
    """The sweep is what removes the need for a separate backfill."""

    with patch(
        f"{_CSA}._cs_download.download_customer_service_performance"
    ) as mock_download:
        # ``credentials`` lives in ``_transactional_assets``, so that is
        # where ``EnvVar`` is looked up, not in this dataset's module.
        with patch(f"{_TA}.EnvVar") as mock_envvar:
            mock_envvar.return_value.get_value.return_value = "val"
            mock_download.return_value = "dir"
            compute_fn = _pipeline().files.op.compute_fn.decorated_fn
            result = compute_fn(MagicMock(), "tok")

    assert result == "dir"
    assert mock_download.call_args.kwargs["lookback_days"] == (
        tiktok_constants.CUSTOMER_SERVICE_HISTORY_DAYS
    )
    assert mock_download.call_args.kwargs["local_dir"] == (
        tiktok_constants.NINJA_KITCHEN.tables[_DATASET].local_dir
    )


def test_the_files_asset_signs_with_the_cx_app_not_the_original() -> None:
    """A token is only valid for the app that issued it.

    Signing with the original app is rejected by TikTok, so the wrong
    ``env`` here is a prod outage rather than a warning -- and nothing else
    in the suite fails if the selection is dropped.
    """

    with patch(f"{_CSA}._cs_download.download_customer_service_performance"):
        # ``credentials`` lives in ``_transactional_assets``, so that is
        # where ``EnvVar`` is looked up, not in this dataset's module.
        with patch(f"{_TA}.EnvVar") as mock_envvar:
            mock_envvar.return_value.get_value.return_value = "val"
            compute_fn = _pipeline().files.op.compute_fn.decorated_fn
            compute_fn(MagicMock(), "tok")

    requested = {call.args[0] for call in mock_envvar.call_args_list}
    cx = tiktok_constants.NINJA_KITCHEN.env_cx
    assert requested == {cx.app_key, cx.app_secret, cx.shop_cipher}


@patch(f"{_TA}._snowflake_ops.SnowflakeOps")
def test_the_load_merges_on_the_support_date(mock_sf_cls) -> None:
    """A rebuild would delete every day older than the endpoint's window.

    The table long outlives the rolling ~88 days the endpoint serves, so an
    overwrite would discard the history this dataset exists to accumulate.
    """

    sf = mock_sf_cls.return_value
    sf.count_duplicates.return_value = 0
    sf.row_count.return_value = 87
    snowflake = MagicMock()
    table = tiktok_constants.NINJA_KITCHEN.tables[_DATASET]

    compute_fn = _pipeline().load.op.compute_fn.decorated_fn
    compute_fn(MagicMock(), snowflake)

    sf.merge_into_table.assert_called_once_with(
        table.table,
        table.stage,
        column_name="customer_service_performance_cx_data",
        unique_key="support_date",
    )
    sf.atomic_copy_into_table.assert_not_called()


def test_every_shop_ingests_customer_service_performance() -> None:
    """Every storefront, every region -- the CX apps all hold the scope."""

    missing = {
        f"{shop.region}_{shop.brand}"
        for shop in tiktok_constants.SHOPS
        if _DATASET not in shop.datasets
    }
    assert missing == set()


def test_the_table_and_stage_carry_the_cx_suffix() -> None:
    """The table name is a contract: dbt sources are written against it.

    ``_CX`` marks the workstream, and the API version is deliberately absent
    so a later endpoint version lands in the same table instead of forcing a
    migration of every model reading it.
    """

    for shop in tiktok_constants.SHOPS:
        table = shop.tables[_DATASET]
        assert table.table.endswith(".CUSTOMER_SERVICE_PERFORMANCE_CX")
        assert "202407" not in table.table
        assert table.stage == f"{table.table}_STAGE"

    # The S3 prefix keeps the dataset's own name, version and all: it is
    # internal to ingestion, and the version identifies the payload shape.
    prefix = tiktok_constants.SHOPS[0].tables[_DATASET].s3_prefix
    assert prefix.endswith("customer_service_performance_202407")
