"""Unit tests for TikTok video performance asset definitions."""

from __future__ import annotations

import pathlib
from typing import Any, cast
from unittest.mock import MagicMock, patch

from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop.assets import main as assets

_VA = "sharkninja.tiktok_shop.assets._video_assets"


def _video(shop_label: str) -> Any:
    """The shop's video asset bundle from the config registry."""

    video = assets.SHOP_BUILDS[shop_label].video
    assert video is not None
    return video


@patch(f"{_VA}._incremental.resolve_list_lookback", return_value=9)
@patch(f"{_VA}._analytics_download.download_video_performance")
@patch(f"{_VA}.dagster.EnvVar")
def test_video_performance_files_asset(
    mock_envvar, mock_download, mock_lookback
) -> None:
    """The list download asks only for the days Snowflake is missing."""

    context = MagicMock()
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp")
    compute_fn: Any = _video(
        "us_ninja_kitchen"
    ).files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    result = compute_fn(cast(Any, context), "tok", MagicMock())
    assert result == pathlib.Path("/tmp")
    mock_lookback.assert_called_once()
    assert mock_download.call_args.kwargs["lookback_days"] == 9


@patch(
    f"{_VA}._incremental.resolve_active_item_ids", return_value=["v1", "v2"]
)
@patch(f"{_VA}._video_detail.download_video_performance_detail")
@patch(f"{_VA}._id_fetcher.fetch_video_ids", return_value=["api1"])
@patch(f"{_VA}.dagster.EnvVar")
def test_video_performance_detail_files_asset(
    mock_envvar, mock_fetch_ids, mock_download, mock_active
) -> None:
    """Detail refreshes the recently active videos, not the catalogue."""

    context = MagicMock()
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp/detail")
    compute_fn: Any = _video(
        "us_ninja_kitchen"
    ).detail_files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    result = compute_fn(cast(Any, context), "tok", MagicMock())
    assert result == pathlib.Path("/tmp/detail")
    mock_active.assert_called_once()
    mock_fetch_ids.assert_not_called()
    assert mock_download.call_args.args[2] == ["v1", "v2"]


@patch(
    f"{_VA}._incremental.resolve_active_item_ids", return_value=["v1", "v2"]
)
@patch(f"{_VA}._video_detail.download_video_performance_detail")
@patch(f"{_VA}._id_fetcher.fetch_video_ids", return_value=["api1"])
@patch(f"{_VA}.dagster.EnvVar")
def test_video_detail_is_tier_gated_from_the_constants(
    mock_envvar, mock_fetch_ids, mock_download, mock_active
) -> None:
    """Nightly video detail is gated, and on the tuned constants.

    The gate is what bounds this pipeline's share of the shared TikTok quota:
    it admits roughly 12% of active videos, and the tier it rejects had a
    median click-through rate of 0.00% in every one of the 21 storefronts live
    when it was measured. Dropping the ``tier`` argument leaves a pipeline that
    still works and costs eight times the requests, so nothing but this fails.

    ``sku_performance_detail`` deliberately passes no tier; see
    ``test_analytics_assets.test_sku_detail_deliberately_passes_no_tier``.
    """

    context = MagicMock()
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp/detail")
    compute_fn: Any = _video(
        "us_ninja_kitchen"
    ).detail_files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    compute_fn(cast(Any, context), "tok", MagicMock())
    tier = mock_active.call_args.args[2].tier
    assert tier is not None
    assert tier.views_key == "views"
    assert tier.gmv_key == "gmv:amount"
    assert tier.min_views == tiktok_constants.VIDEO_DETAIL_TIER_MIN_VIEWS
    assert tier.window_days == tiktok_constants.VIDEO_DETAIL_TIER_WINDOW_DAYS


@patch(f"{_VA}._incremental.resolve_active_item_ids", return_value=None)
@patch(f"{_VA}._video_detail.download_video_performance_detail")
@patch(f"{_VA}._id_fetcher.fetch_video_ids", return_value=["api1", "api2"])
@patch(f"{_VA}.dagster.EnvVar")
def test_video_detail_falls_back_to_the_api_on_a_first_load(
    mock_envvar, mock_fetch_ids, mock_download, mock_active
) -> None:
    """With no list history there is nothing to narrow against."""

    context = MagicMock()
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp/detail")
    compute_fn: Any = _video(
        "us_ninja_kitchen"
    ).detail_files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    compute_fn(cast(Any, context), "tok", MagicMock())
    mock_fetch_ids.assert_called_once()
    assert mock_download.call_args.args[2] == ["api1", "api2"]


@patch(f"{_VA}._incremental.resolve_active_item_ids", return_value=[])
@patch(f"{_VA}._video_detail.download_video_performance_detail")
@patch(f"{_VA}._id_fetcher.fetch_video_ids", return_value=["api1", "api2"])
@patch(f"{_VA}.dagster.EnvVar")
def test_a_quiet_shop_does_not_walk_the_catalogue(
    mock_envvar, mock_fetch_ids, mock_download, mock_active
) -> None:
    """No active videos means no work, not a full catalogue discovery.

    The shared app-group rate limit is what makes this distinction matter:
    treating a quiet week as a first load would send thousands of requests
    for videos whose detail rows are already current.
    """

    context = MagicMock()
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp/detail")
    compute_fn: Any = _video(
        "us_ninja_kitchen"
    ).detail_files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    compute_fn(cast(Any, context), "tok", MagicMock())
    mock_fetch_ids.assert_not_called()
    assert mock_download.call_args.args[2] == []


@patch(
    f"{_VA}.utils.upload_directory_to_s3",
    return_value="prefix",
)
def test_video_performance_in_s3_asset(mock_upload) -> None:
    context = MagicMock()
    compute_fn: Any = _video(
        "us_ninja_kitchen"
    ).in_s3.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    prefix = compute_fn(cast(Any, context), pathlib.Path("/tmp"), MagicMock())
    assert prefix == "prefix"
    mock_upload.assert_called_once()


@patch(
    f"{_VA}.utils.upload_directory_to_s3",
    return_value="prefix",
)
def test_video_performance_detail_in_s3_asset(mock_upload) -> None:
    context = MagicMock()
    compute_fn: Any = _video(
        "us_ninja_kitchen"
    ).detail_in_s3.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    prefix = compute_fn(cast(Any, context), pathlib.Path("/tmp"), MagicMock())
    assert prefix == "prefix"
    mock_upload.assert_called_once()


@patch(f"{_VA}._snowflake_ops.SnowflakeOps")
def test_snowflake_video_performance_stage_and_table_asset(
    mock_sf_cls,
) -> None:
    context = MagicMock()
    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    tiktok_s3_resource = MagicMock()
    compute_fn: Any = _video(
        "us_ninja_kitchen"
    ).stage_and_table.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    result = compute_fn(
        cast(Any, context), "prefix", snowflake, tiktok_s3_resource
    )
    assert result == (
        assets.tiktok_constants.NINJA_KITCHEN.tables[
            "video_performance"
        ].stage,
        assets.tiktok_constants.NINJA_KITCHEN.tables[
            "video_performance"
        ].table,
    )
    mock_sf = mock_sf_cls.return_value
    mock_sf.create_table.assert_called_once()
    mock_sf.create_stage.assert_called_once()


@patch(f"{_VA}._snowflake_ops.SnowflakeOps")
def test_snowflake_video_performance_detail_stage_and_table_asset(
    mock_sf_cls,
) -> None:
    context = MagicMock()
    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    tiktok_s3_resource = MagicMock()
    compute_fn: Any = _video(
        "us_ninja_kitchen"
    ).detail_stage_and_table.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    result = compute_fn(
        cast(Any, context), "prefix", snowflake, tiktok_s3_resource
    )
    assert result == (
        assets.tiktok_constants.NINJA_KITCHEN.tables[
            "video_performance_detail"
        ].stage,
        assets.tiktok_constants.NINJA_KITCHEN.tables[
            "video_performance_detail"
        ].table,
    )
    mock_sf = mock_sf_cls.return_value
    mock_sf.create_table.assert_called_once()
    mock_sf.create_stage.assert_called_once()


@patch(f"{_VA}._snowflake_ops.SnowflakeOps")
def test_load_video_performance_to_snowflake_asset(mock_sf_cls) -> None:
    context = MagicMock()
    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = _video(
        "us_ninja_kitchen"
    ).load.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    compute_fn(cast(Any, context), snowflake)
    mock_sf = mock_sf_cls.return_value
    mock_sf.merge_dated_into_table.assert_called_once()
    args, kwargs = mock_sf.merge_dated_into_table.call_args
    assert args[0] == (
        tiktok_constants.NINJA_KITCHEN.tables["video_performance"].table
    )
    assert kwargs["column_name"] == "video_performance_data"
    assert kwargs["keys"].unique_key == "id"
    assert kwargs["keys"].date_key == "date"
    mock_sf.atomic_copy_into_table.assert_not_called()
    mock_sf.truncate_table.assert_not_called()


@patch(f"{_VA}._snowflake_ops.SnowflakeOps")
def test_load_video_performance_detail_to_snowflake_asset(
    mock_sf_cls,
) -> None:
    context = MagicMock()
    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = _video(
        "us_ninja_kitchen"
    ).detail_load.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    compute_fn(cast(Any, context), snowflake)
    mock_sf = mock_sf_cls.return_value
    mock_sf.merge_into_table.assert_called_once_with(
        tiktok_constants.NINJA_KITCHEN.tables[
            "video_performance_detail"
        ].table,
        tiktok_constants.NINJA_KITCHEN.tables[
            "video_performance_detail"
        ].stage,
        column_name="video_performance_detail_data",
        unique_key="video_id",
    )
    mock_sf.atomic_copy_into_table.assert_not_called()
    mock_sf.truncate_table.assert_not_called()
