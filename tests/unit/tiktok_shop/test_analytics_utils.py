"""Unit tests for TikTok Shop analytics download utilities."""

from __future__ import annotations

import json
import pathlib
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.tiktok_shop import constants
from sharkninja.tiktok_shop.assets import (
    _analytics_download,
    _detail_common,
    _id_fetcher,
    utils,
)

_AD = "sharkninja.tiktok_shop.assets._analytics_download"
_IDF = "sharkninja.tiktok_shop.assets._id_fetcher"


@patch(f"{_AD}._download_daily_paginated")
@patch(f"{_AD}.utils.clear_json_files")
def test_download_sku_performance(mock_clear, mock_download) -> None:
    """SKU performance delegates to the daily paginated downloader."""

    context = MagicMock()
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output = _analytics_download.download_sku_performance(
        context, creds, local_dir="/tmp/sku", lookback_days=3
    )
    assert output == pathlib.Path("/tmp/sku")
    mock_clear.assert_called_once_with(pathlib.Path("/tmp/sku"))
    mock_download.assert_called_once()
    args = mock_download.call_args.args
    template = args[2]
    assert template.item_field == "skus"
    assert template.file_prefix == "sku_performance"
    assert args[4] == 3
    assert template.uri.endswith("/analytics/202509/shop_skus/performance")


@patch(f"{_AD}._download_daily_paginated")
@patch(f"{_AD}.utils.clear_json_files")
def test_download_sku_performance_rejects_a_useless_window(
    mock_clear, mock_download
) -> None:
    """A window that would download nothing is refused before any request.

    Zero downloads no files while still reporting success, and the S3
    mirror plus ``INSERT OVERWRITE`` would then empty the live table.
    """

    context = MagicMock()
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    for bad in (
        0,
        -1,
        constants.SKU_PERFORMANCE_FULL_REFRESH_LOOKBACK_DAYS + 1,
    ):
        with pytest.raises(ValueError, match="lookback_days must be between"):
            _analytics_download.download_sku_performance(
                context, creds, local_dir="/tmp/sku", lookback_days=bad
            )
    mock_download.assert_not_called()
    mock_clear.assert_not_called()


@patch(f"{_AD}._SKU_DETAIL_FETCHER")
@patch(f"{_AD}._id_fetcher.fetch_sku_ids")
def test_download_sku_performance_detail(
    mock_fetch_ids, mock_fetcher, tmp_path
) -> None:
    """SKU detail discovers IDs then writes one JSON array of records."""

    context = MagicMock()
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output_dir = tmp_path / "sku_detail"
    mock_fetch_ids.return_value = ["sku1", "sku2"]
    mock_fetcher.fetch_for_range.return_value = _detail_common.DetailResults(
        [{"sku_id": "sku1", "gmv": 1}, {"sku_id": "sku2", "gmv": 2}], [], []
    )
    result = _analytics_download.download_sku_performance_detail(
        context, creds, local_dir=str(output_dir), lookback_days=179
    )
    assert result == output_dir
    mock_fetch_ids.assert_called_once_with(context, creds, lookback_days=179)
    passed_ids = mock_fetcher.fetch_for_range.call_args.args[2]
    assert passed_ids == ["sku1", "sku2"]
    written = output_dir / "sku_performance_detail.json"
    assert written.exists()
    data = json.loads(written.read_text())
    assert data[0]["sku_id"] == "sku1"


@patch(f"{_AD}._SKU_DETAIL_FETCHER")
@patch(f"{_AD}._id_fetcher.fetch_sku_ids")
def test_download_sku_performance_detail_writes_a_partial_run(
    mock_fetch_ids, mock_fetcher, tmp_path
) -> None:
    """A run that lost some SKUs still writes the ones it retrieved.

    The load merges on sku_id, so the SKUs that were not fetched keep their
    existing rows and the ones that were are an improvement. Discarding the
    file would leave the table staler than accepting it.
    """

    context = MagicMock()
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output_dir = tmp_path / "sku_detail"
    mock_fetch_ids.return_value = ["sku1", "sku2"]
    mock_fetcher.fetch_for_range.return_value = _detail_common.DetailResults(
        [{"sku_id": "sku1"}], [], ["sku2"]
    )
    _analytics_download.download_sku_performance_detail(
        context, creds, local_dir=str(output_dir), lookback_days=179
    )
    assert (output_dir / "sku_performance_detail.json").exists()


@patch(f"{_AD}._SKU_DETAIL_FETCHER")
@patch(f"{_AD}._id_fetcher.fetch_sku_ids")
def test_download_sku_performance_detail_cleans_output(
    mock_fetch_ids, mock_fetcher, tmp_path
) -> None:
    """Stale JSON files are removed before the detail file is written."""

    context = MagicMock()
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output_dir = tmp_path / "sku_detail"
    output_dir.mkdir()
    (output_dir / "old.json").write_text("[]")
    mock_fetch_ids.return_value = ["sku1"]
    mock_fetcher.fetch_for_range.return_value = _detail_common.DetailResults(
        [{"sku_id": "sku1"}], [], []
    )
    _analytics_download.download_sku_performance_detail(
        context, creds, local_dir=str(output_dir), lookback_days=30
    )
    assert not (output_dir / "old.json").exists()
    assert (output_dir / "sku_performance_detail.json").exists()


@patch(f"{_IDF}._fetch_all_ids")
def test_fetch_sku_ids(mock_fetch_all) -> None:
    """SKU IDs are fetched from the SKU performance list endpoint."""

    context = MagicMock()
    creds = utils.ApiCredentials("tok", "k", "s", "cipher")
    mock_fetch_all.return_value = ["sku1", "sku2"]
    result = _id_fetcher.fetch_sku_ids(context, creds, lookback_days=10)
    assert result == ["sku1", "sku2"]
    params = mock_fetch_all.call_args.args[2]
    assert params.item_field == "skus"
    assert params.uri.endswith("/analytics/202509/shop_skus/performance")
    assert params.extra_query["shop_cipher"] == "cipher"
    assert mock_fetch_all.call_args.args[3] == "sku_id"


@patch(f"{_IDF}._fetch_page")
def test_fetch_video_ids(mock_fetch) -> None:
    """Video IDs are de-duplicated across every page of the list walk."""

    context = MagicMock()
    mock_fetch.side_effect = [
        {
            "data": {
                "shop_videos": [{"id": "v1"}, {"id": "v2"}],
                "next_page_token": "tok2",
            }
        },
        {
            "data": {
                "shop_videos": [{"id": "v3"}, {"id": "v1"}],
                "next_page_token": None,
            }
        },
    ]
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    ids = _id_fetcher.fetch_video_ids(context, creds)
    assert ids == ["v1", "v2", "v3"]
    assert mock_fetch.call_count == 2


@patch(f"{_IDF}.time.sleep")
@patch(f"{_IDF}._fetch_page")
def test_id_walk_refetches_a_mid_walk_glitch_page(mock_fetch, _sleep) -> None:
    """A glitch page is refetched instead of ending the ID walk early.

    Without the guard the walk would stop at ``v1``/``v2`` and the detail
    load would overwrite the table without ``v3``.
    """

    context = MagicMock()
    mock_fetch.side_effect = [
        {
            "data": {
                "shop_videos": [{"id": "v1"}, {"id": "v2"}],
                "total_count": 3,
                "next_page_token": "tok2",
            }
        },
        # Glitch: no items, total_count=0, no token, while 3 are expected.
        {"data": {"shop_videos": [], "total_count": 0}},
        {
            "data": {
                "shop_videos": [{"id": "v3"}],
                "total_count": 3,
                "next_page_token": None,
            }
        },
    ]
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    ids = _id_fetcher.fetch_video_ids(context, creds)
    assert ids == ["v1", "v2", "v3"]
    assert mock_fetch.call_count == 3


@patch(f"{_IDF}.time.sleep")
@patch(f"{_IDF}._fetch_page")
def test_id_walk_gives_up_after_the_glitch_refetch_budget(
    mock_fetch, _sleep
) -> None:
    """A permanent glitch ends the walk and warns rather than looping."""

    first = {
        "data": {
            "shop_videos": [{"id": "v1"}],
            "total_count": 9,
            "next_page_token": "tok2",
        }
    }
    glitch = {"data": {"shop_videos": [], "total_count": 0}}
    mock_fetch.side_effect = [first] + [glitch] * 10
    context = MagicMock()
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    ids = _id_fetcher.fetch_video_ids(context, creds)
    assert ids == ["v1"]
    # One real page plus exactly the refetch budget, then the walk ends.
    assert mock_fetch.call_count == 1 + constants.GLITCH_PAGE_MAX_REFETCHES + 1
    assert "keeping the result" in str(
        context.log.warning.call_args_list[-1].args
    )


@patch(f"{_IDF}._fetch_page")
def test_id_walk_ignores_a_self_contradictory_zero_total(mock_fetch) -> None:
    """A ``total_count=0`` alongside collected IDs is not trusted."""

    context = MagicMock()
    mock_fetch.side_effect = [
        {
            "data": {
                "shop_videos": [{"id": "v1"}],
                "total_count": 0,
                "next_page_token": None,
            }
        },
    ]
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    assert _id_fetcher.fetch_video_ids(context, creds) == ["v1"]


@patch(f"{_AD}.utils.download_paginated_data")
@patch(f"{_AD}.utils.inject_date_into_page_files")
@patch(f"{_AD}.pathlib.Path.mkdir")
def test_download_video_performance(
    mock_mkdir, mock_inject, mock_download
) -> None:
    """The video performance list is fetched one day at a time."""

    context = MagicMock()
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output = _analytics_download.download_video_performance(
        context, creds, local_dir="/tmp/video_perf", lookback_days=2
    )
    assert output == pathlib.Path("/tmp/video_perf")
    assert mock_download.call_count == 2
    assert mock_inject.call_count == 2


@patch(f"{_AD}.utils.download_paginated_data")
@patch(f"{_AD}.utils.inject_date_into_page_files")
@patch(f"{_AD}.pathlib.Path.mkdir")
def test_download_daily_paginated_skips_invalid_date_range(
    mock_mkdir, mock_inject, mock_download
) -> None:
    """A day outside the shop's valid range (code 28001022) is skipped.

    A newer shop simply has fewer days of history, so the day is dropped
    rather than failing the whole run.
    """

    context = MagicMock()
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    template = utils.DownloadParams(
        uri="https://x",
        item_field="skus",
        file_prefix="sku_performance",
        extra_query={},
    )
    invalid = utils.TikTokAPIError(
        "API Error: 28001022",
        metadata=utils._TikTokErrorMetadata(
            status_code=200, payload={"code": 28001022}
        ),
    )
    # First (oldest) day is outside range; second day succeeds.
    mock_download.side_effect = [invalid, None]

    _analytics_download._download_daily_paginated(
        context, creds, template, pathlib.Path("/tmp/x"), lookback_days=2
    )

    assert mock_download.call_count == 2
    # Date injection only runs for the day that downloaded successfully.
    assert mock_inject.call_count == 1


@patch(f"{_AD}.utils.download_paginated_data")
@patch(f"{_AD}.utils.inject_date_into_page_files")
@patch(f"{_AD}.pathlib.Path.mkdir")
def test_download_daily_paginated_reraises_other_errors(
    mock_mkdir, mock_inject, mock_download
) -> None:
    """A non-skippable TikTok error aborts the download."""

    context = MagicMock()
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    template = utils.DownloadParams(
        uri="https://x",
        item_field="skus",
        file_prefix="sku_performance",
        extra_query={},
    )
    other = utils.TikTokAPIError(
        "API Error: 50002",
        metadata=utils._TikTokErrorMetadata(
            status_code=400, payload={"code": 50002}
        ),
    )
    mock_download.side_effect = other

    with pytest.raises(utils.TikTokAPIError):
        _analytics_download._download_daily_paginated(
            context, creds, template, pathlib.Path("/tmp/x"), lookback_days=2
        )


def test_discovered_ids_pass_through_below_the_cap() -> None:
    """The narrow path is the normal one; this must not disturb it."""

    context = MagicMock()
    ids = [f"item{n}" for n in range(10)]

    assert _id_fetcher.cap_discovered_ids(context, ids, "video") == ids
    context.log.warning.assert_not_called()


def test_a_first_load_cannot_ask_for_a_whole_catalogue() -> None:
    """The discovery walk carries its own cap, below any catalogue size.

    Without a list table the ids come from the catalogue endpoint, and the
    detail endpoint costs one request per item against a quota shared by
    every shop. The backlog cap is a ceiling over an already-gated selection
    and sits above every catalogue, so reusing it here would not bind at all
    and a large storefront would reissue the request volume the incremental
    refresh exists to remove.
    """

    context = MagicMock()
    cap = constants.DETAIL_DISCOVERY_MAX_ITEMS_PER_RUN
    ids = [f"item{n}" for n in range(cap + 500)]

    capped = _id_fetcher.cap_discovered_ids(context, ids, "video")

    assert len(capped) == cap
    assert capped == ids[:cap]
    context.log.warning.assert_called_once()


def test_the_discovery_cap_stays_below_every_catalogue() -> None:
    """A cap above catalogue size would not bind, which is the whole point.

    The largest storefront holds ~147,000 videos, and the backlog cap sits
    above that because it bounds an already-gated selection. Pointing the
    discovery walk at the backlog cap would leave the fallback free to reissue
    a full-catalogue fan-out against the shared quota.
    """

    assert (
        constants.DETAIL_DISCOVERY_MAX_ITEMS_PER_RUN
        < constants.DETAIL_MAX_ITEMS_PER_RUN
    )
    assert constants.DETAIL_DISCOVERY_MAX_ITEMS_PER_RUN < 147_000
    # The slot a first load has to finish inside is three hours at the
    # narrowest: a shop starting at 00:00 against a 03:00 morning slot.
    assert (
        constants.DETAIL_DISCOVERY_MAX_ITEMS_PER_RUN
        * constants.DETAIL_REQUEST_DELAY_SECONDS
        < 3 * 60 * 60
    )
