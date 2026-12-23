"""Unit tests for the TikTok Shop 202605 performance funnel pipelines."""

from __future__ import annotations

import datetime
import json
import pathlib
from typing import Any, Optional, cast
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.tiktok_shop import _snowflake
from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop.assets import _performance_download
from sharkninja.tiktok_shop.assets import main as assets
from sharkninja.tiktok_shop.assets import utils

_PD = "sharkninja.tiktok_shop.assets._performance_download"
_TA = "sharkninja.tiktok_shop.assets._transactional_assets"
_SHOP = "us_ninja_kitchen"


def _context(lookback_days: int = 7) -> Any:
    context = MagicMock()
    context.op_config = {"lookback_days": lookback_days}
    return context


def _creds() -> utils.ApiCredentials:
    return utils.ApiCredentials("tok", "key", "secret", "cipher")


def _api_error(code: int, status_code: int) -> utils.TikTokAPIError:
    return utils.TikTokAPIError(
        f"API Error: {code}",
        metadata=utils._TikTokErrorMetadata(
            status_code=status_code, payload={"code": code}
        ),
    )


# ── downloads ─────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "download, uri_suffix, item_field, filter_key, filter_value",
    [
        (
            "download_video_performance_funnel",
            "/analytics/202605/shop_videos/performance",
            "videos",
            "account_type",
            "ALL",
        ),
        (
            "download_product_performance_funnel",
            "/analytics/202605/shop_products/performance",
            "products",
            "product_status_filter",
            "ALL",
        ),
    ],
)
@patch(f"{_PD}.utils.inject_date_into_page_files")
@patch(f"{_PD}.utils.download_paginated_data")
def test_funnel_download_targets_the_202605_list_endpoint(
    mock_download,
    mock_inject,
    download,
    uri_suffix,
    item_field,
    filter_key,
    filter_value,
    tmp_path,
) -> None:
    """Both funnels are signed GETs against the paginated 202605 lists.

    Every account type and product status is requested so affiliate videos
    and products that went inactive mid-window still report their days.
    """

    getattr(_performance_download, download)(
        MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=1
    )

    params = mock_download.call_args.kwargs["params"]
    assert params.uri.endswith(uri_suffix)
    assert params.item_field == item_field
    assert params.extra_query[filter_key] == filter_value
    assert params.extra_query["currency"] == "USD"
    assert params.extra_query["page_size"] == 100
    # A body would make this a POST and change the signature base string.
    assert params.is_get is True


@patch(f"{_PD}.utils.inject_date_into_page_files")
@patch(f"{_PD}.utils.download_paginated_data")
def test_funnel_downloads_one_day_at_a_time(
    mock_download, mock_inject, tmp_path
) -> None:
    """Each day is its own request, and every record is stamped with it.

    The endpoints report a window's totals with no per-record date, so a
    ranged call could not produce a dated series.
    """

    output = _performance_download.download_video_performance_funnel(
        MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=3
    )

    assert output == tmp_path
    assert mock_download.call_count == 3
    assert mock_inject.call_count == 3
    windows = [
        (
            call.kwargs["params"].extra_query["start_date_ge"],
            call.kwargs["params"].extra_query["end_date_lt"],
        )
        for call in mock_download.call_args_list
    ]
    # end_date_lt is exclusive, so one day is a half-open one-day range.
    for start, end in windows:
        start_date = datetime.date.fromisoformat(start)
        assert datetime.date.fromisoformat(
            end
        ) - start_date == datetime.timedelta(days=1)
    assert windows == sorted(windows), "oldest day must be fetched first"
    today = datetime.datetime.now(datetime.timezone.utc).date()
    # Today is still accumulating, so the window ends with yesterday.
    assert datetime.date.fromisoformat(
        windows[-1][0]
    ) == today - datetime.timedelta(days=1)


@patch(f"{_PD}.utils.inject_date_into_page_files")
@patch(f"{_PD}.utils.download_paginated_data")
def test_funnel_skips_days_outside_the_api_range(
    mock_download, mock_inject, tmp_path
) -> None:
    """A day before the shop's history is skipped, not fatal."""

    mock_download.side_effect = [_api_error(28001022, 200), None]

    _performance_download.download_product_performance_funnel(
        MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=2
    )

    assert mock_download.call_count == 2
    # Only the day that returned data is stamped.
    assert mock_inject.call_count == 1


@patch(f"{_PD}.utils.download_paginated_data")
def test_funnel_reraises_other_api_errors(mock_download, tmp_path) -> None:
    mock_download.side_effect = _api_error(50002, 400)
    with pytest.raises(utils.TikTokAPIError):
        _performance_download.download_product_performance_funnel(
            MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=2
        )


@pytest.mark.parametrize(
    "lookback_days",
    [0, -1, tiktok_constants.PERFORMANCE_MAX_HISTORY_DAYS + 1],
)
def test_window_rejects_unusable_lookbacks(lookback_days, tmp_path) -> None:
    """Zero would silently download nothing; beyond the floor is rejected."""

    with pytest.raises(ValueError, match="lookback_days must be between"):
        _performance_download.download_product_performance_funnel(
            MagicMock(),
            _creds(),
            local_dir=str(tmp_path),
            lookback_days=lookback_days,
        )


def test_download_clears_stale_files_first(tmp_path) -> None:
    """The S3 upload mirrors this directory, so windows must not mix."""

    stale = tmp_path / "video_performance_funnel_2020-01-01_page_1.json"
    stale.write_text("[]")
    with patch(f"{_PD}.utils.download_paginated_data"), patch(
        f"{_PD}.utils.inject_date_into_page_files"
    ):
        _performance_download.download_video_performance_funnel(
            MagicMock(), _creds(), local_dir=str(tmp_path), lookback_days=1
        )
    assert not stale.exists()


def test_inject_date_stamps_every_record(tmp_path) -> None:
    """The stamped day is what the merge keys on, alongside the entity."""

    page_file = tmp_path / "video_performance_funnel_2026-08-01_page_1.json"
    page_file.write_text(json.dumps([{"id": "v1"}, {"id": "v2"}]))

    utils.inject_date_into_page_files(
        tmp_path,
        "video_performance_funnel_2026-08-01",
        datetime.date(2026, 8, 1),
    )

    records = json.loads(page_file.read_text())
    assert all(record["date"] == "2026-08-01" for record in records)
    assert [record["id"] for record in records] == ["v1", "v2"]


# ── assets ────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "dataset, downloader",
    [
        ("video_performance_funnel", "download_video_performance_funnel"),
        ("product_performance_funnel", "download_product_performance_funnel"),
    ],
)
def test_funnel_files_asset_honours_an_explicit_override(
    dataset, downloader
) -> None:
    """A positive op config wins outright, for a deliberate one-off pull."""

    with patch(f"{_TA}._performance_download.{downloader}") as mock_download:
        with patch(f"{_TA}.EnvVar") as mock_envvar:
            mock_envvar.return_value.get_value.return_value = "val"
            mock_download.return_value = pathlib.Path("/tmp")
            compute_fn: Any = (
                assets.SHOP_BUILDS[_SHOP]
                .pipelines[dataset]
                .files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
            )
            result = compute_fn(_context(lookback_days=30), "tok", MagicMock())

    assert result == pathlib.Path("/tmp")
    assert mock_download.call_args.kwargs["lookback_days"] == 30
    assert mock_download.call_args.kwargs["local_dir"] == (
        tiktok_constants.NINJA_KITCHEN.tables[dataset].local_dir
    )


@pytest.mark.parametrize(
    "dataset", ["video_performance_funnel", "product_performance_funnel"]
)
@patch(f"{_TA}._snowflake_ops.SnowflakeOps")
def test_funnel_load_merges_on_entity_and_day(mock_sf_cls, dataset) -> None:
    """Keying on the entity alone would collapse its days into one row.

    Also pins the reported row count. The load returns it as asset metadata
    so an operator can see the table's size after a run; discarding the
    result here would let that return disappear with the test still green.
    """

    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()
    mock_sf = mock_sf_cls.return_value
    mock_sf.row_count.return_value = 4321
    compute_fn: Any = (
        assets.SHOP_BUILDS[_SHOP]
        .pipelines[dataset]
        .load.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    result = compute_fn(cast(Any, MagicMock()), snowflake)

    table = tiktok_constants.NINJA_KITCHEN.tables[dataset]
    mock_sf.merge_dated_into_table.assert_called_once_with(
        table.table,
        table.stage,
        column_name=f"{dataset}_data",
        keys=_snowflake.DatedMergeKeys(unique_key="id", date_key="date"),
    )
    # A rebuild would discard everything older than the API's 180-day floor.
    mock_sf.atomic_copy_into_table.assert_not_called()
    # The count is the table's total, not this run's contribution.
    mock_sf.row_count.assert_called_once_with(table.table)
    assert result.metadata == {"row_count": 4321}


@patch(f"{_TA}._snowflake_ops.SnowflakeOps")
def test_funnel_stage_and_table_asset(mock_sf_cls) -> None:
    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()
    compute_fn: Any = (
        assets.SHOP_BUILDS[_SHOP]
        .pipelines["video_performance_funnel"]
        .stage_and_table.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    result = compute_fn(  # type: ignore[call-arg]
        cast(Any, MagicMock()), "prefix", snowflake, MagicMock()
    )

    table = tiktok_constants.NINJA_KITCHEN.tables["video_performance_funnel"]
    assert result == (table.stage, table.table)
    mock_sf_cls.return_value.create_table.assert_called_once_with(
        table.table, "video_performance_funnel_data"
    )


# ── window resolution ─────────────────────────────────────────────────────


def _resolved_window(latest: Optional[datetime.date], override: int) -> int:
    """The window the files asset derives for a given stored watermark."""

    with patch(f"{_TA}._snowflake_ops.SnowflakeOps") as mock_sf_cls:
        mock_sf_cls.return_value.latest_dated_row.return_value = latest
        with patch(
            f"{_TA}._performance_download.download_video_performance_funnel"
        ) as mock_download:
            with patch(f"{_TA}.EnvVar") as mock_envvar:
                mock_envvar.return_value.get_value.return_value = "val"
                compute_fn: Any = (
                    assets.SHOP_BUILDS[_SHOP]
                    .pipelines["video_performance_funnel"]
                    .files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
                )
                compute_fn(
                    _context(lookback_days=override), "tok", MagicMock()
                )
    return mock_download.call_args.kwargs["lookback_days"]


def test_first_load_takes_the_widest_window_the_api_serves() -> None:
    """An empty or absent table backfills without anyone triggering it."""

    assert (
        _resolved_window(None, 0)
        == tiktok_constants.PERFORMANCE_MAX_HISTORY_DAYS
    )


def test_current_table_still_refetches_the_restatement_window() -> None:
    """Resuming from the watermark alone would stop catching restatements.

    The endpoints revise recent days as attribution settles, so a table that
    is already current must still re-merge the last few days.
    """

    yesterday = datetime.datetime.now(datetime.timezone.utc).date() - (
        datetime.timedelta(days=1)
    )
    assert (
        _resolved_window(yesterday, 0)
        == tiktok_constants.PERFORMANCE_LOOKBACK_DAYS
    )


def test_a_gap_widens_the_window_to_close_it() -> None:
    """This is what replaces the weekly full sweep."""

    stale = datetime.datetime.now(datetime.timezone.utc).date() - (
        datetime.timedelta(days=40)
    )
    assert _resolved_window(stale, 0) == 40


def test_a_gap_older_than_the_api_floor_is_capped() -> None:
    """Requesting beyond the floor only earns rejected days."""

    ancient = datetime.datetime.now(datetime.timezone.utc).date() - (
        datetime.timedelta(days=900)
    )
    assert (
        _resolved_window(ancient, 0)
        == tiktok_constants.PERFORMANCE_MAX_HISTORY_DAYS
    )


def test_override_is_capped_at_the_api_floor() -> None:
    assert (
        _resolved_window(None, 9999)
        == tiktok_constants.PERFORMANCE_MAX_HISTORY_DAYS
    )


def test_every_merge_dataset_job_has_no_baked_in_window() -> None:
    """One job per dataset; the window comes from the table, not the job."""

    jobs = assets.SHOP_BUILDS[_SHOP].jobs
    for dataset in tiktok_constants.MERGE_DATASETS:
        assert jobs[dataset].config is None
        assert f"{dataset}_full_sweep" not in jobs
