"""Unit tests for TikTok video performance detail helpers."""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

from sharkninja.tiktok_shop.assets import _detail_common
from sharkninja.tiktok_shop.assets._video_detail import (
    download_video_performance_detail,
)
from sharkninja.tiktok_shop.assets.utils import ApiCredentials

_MODULE = "sharkninja.tiktok_shop.assets._video_detail"
_AUTH = ApiCredentials("tok", "k", "s", "c")


# -- download_video_performance_detail --------------------------------------


@patch(f"{_MODULE}._VIDEO_FETCHER")
def test_download_video_performance_detail(mock_fetcher, tmp_path) -> None:
    context = MagicMock()
    output_dir = tmp_path / "output"
    mock_fetcher.fetch_for_range.return_value = _detail_common.DetailResults(
        [{"video_id": "v1", "metric": 1}], [], []
    )
    result = download_video_performance_detail(
        context,
        _AUTH,
        ["v1"],
        local_dir=str(output_dir),
        lookback_days=179,
    )
    assert result == output_dir
    assert (output_dir / "video_performance_detail.json").exists()
    data = json.loads(
        (output_dir / "video_performance_detail.json").read_text()
    )
    assert len(data) == 1
    assert data[0]["video_id"] == "v1"


@patch(f"{_MODULE}._VIDEO_FETCHER")
def test_download_video_performance_detail_cleans_output(
    mock_fetcher, tmp_path
) -> None:
    context = MagicMock()
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "old.json").write_text("[]")

    mock_fetcher.fetch_for_range.return_value = _detail_common.DetailResults(
        [{"video_id": "v1"}], [], []
    )
    download_video_performance_detail(
        context,
        _AUTH,
        ["v1"],
        local_dir=str(output_dir),
        lookback_days=179,
    )
    assert not (output_dir / "old.json").exists()
