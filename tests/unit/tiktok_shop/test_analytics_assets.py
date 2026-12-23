"""Unit tests for TikTok Shop analytics asset definitions."""

from __future__ import annotations

import pathlib
from typing import Any, cast
from unittest.mock import MagicMock, patch

from sharkninja.tiktok_shop.assets import _analytics_assets as analytics
from sharkninja.tiktok_shop.assets import main

_AN = "sharkninja.tiktok_shop.assets._analytics_assets"
_PREFIX = "us_ninja_kitchen_"
_CFG = analytics.tiktok_constants.NINJA_KITCHEN


_SKU_FIELDS = {
    f"{_PREFIX}sku_performance_files": "files",
    f"{_PREFIX}sku_performance_in_s3": "in_s3",
    f"{_PREFIX}sku_performance_stage_and_table": "stage_and_table",
    f"{_PREFIX}load_sku_performance_to_snowflake": "load",
    f"{_PREFIX}sku_performance_detail_files": "detail_files",
    f"{_PREFIX}sku_performance_detail_in_s3": "detail_in_s3",
    f"{_PREFIX}sku_performance_detail_stage_and_table": (
        "detail_stage_and_table"
    ),
    f"{_PREFIX}load_sku_performance_detail_to_snowflake": "detail_load",
}


def _compute_fn(asset_name: str) -> Any:
    sku = main.SHOP_BUILDS["us_ninja_kitchen"].sku
    assert sku is not None
    asset_def = getattr(sku, _SKU_FIELDS[asset_name])
    return asset_def.op.compute_fn.decorated_fn


def test_full_refresh_jobs_registered() -> None:
    """SKU jobs exist for exactly the shops whose footprint includes SKU."""

    sku_shops = [
        shop
        for shop in analytics.tiktok_constants.SHOPS
        if "sku_performance" in shop.datasets
    ]
    sku_jobs = {
        label: {
            dataset: job
            for dataset, job in build.jobs.items()
            if dataset.startswith("sku_performance")
        }
        for label, build in main.SHOP_BUILDS.items()
        if build.sku is not None
    }
    assert len(sku_jobs) == len(sku_shops)
    for shop_jobs in sku_jobs.values():
        assert set(shop_jobs) == {
            "sku_performance",
            "sku_performance_detail",
        }


@patch(f"{_AN}._incremental.resolve_list_lookback", return_value=12)
@patch(f"{_AN}._analytics_download.download_sku_performance")
@patch(f"{_AN}.dagster.EnvVar")
def test_sku_performance_files_asset(
    mock_envvar, mock_download, mock_lookback
) -> None:
    """The SKU files asset downloads only the days Snowflake is missing.

    Dagster fills ``op_config`` with the schema default on every scheduled
    run, so the default has to be a sentinel; a non-zero one would look like
    an explicit override and discard the computed window entirely.
    """

    context = MagicMock()
    context.op_config = {"lookback_days": 0}
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp/sku")
    result = _compute_fn(f"{_PREFIX}sku_performance_files")(
        cast(Any, context), "tok", MagicMock()
    )
    assert result == pathlib.Path("/tmp/sku")
    mock_lookback.assert_called_once()
    assert mock_download.call_args.kwargs["lookback_days"] == 12


def test_sku_list_config_default_is_a_sentinel() -> None:
    """The schedule-supplied default must not read as an override."""

    field = analytics._SKU_PERFORMANCE_CONFIG_SCHEMA["lookback_days"]
    assert field.default_value == 0


@patch(f"{_AN}._incremental.resolve_list_lookback", return_value=12)
@patch(f"{_AN}._analytics_download.download_sku_performance")
@patch(f"{_AN}.dagster.EnvVar")
def test_sku_performance_files_config_overrides_the_window(
    mock_envvar, mock_download, mock_lookback
) -> None:
    """A positive op config wins, for a deliberate one-off pull."""

    context = MagicMock()
    context.op_config = {"lookback_days": 7}
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp/sku")
    _compute_fn(f"{_PREFIX}sku_performance_files")(
        cast(Any, context), "tok", MagicMock()
    )
    assert mock_download.call_args.kwargs["lookback_days"] == 7


@patch(f"{_AN}._incremental.resolve_list_lookback", return_value=12)
@patch(f"{_AN}._analytics_download.download_sku_performance")
@patch(f"{_AN}.dagster.EnvVar")
def test_sku_performance_files_clamps_an_oversized_override(
    mock_envvar, mock_download, mock_lookback
) -> None:
    """An override beyond the API ceiling is capped, not passed through.

    The config description promises the cap, and the downloader rejects
    anything larger outright, so passing it through would fail the run rather
    than fetch more.
    """

    context = MagicMock()
    context.op_config = {"lookback_days": 900}
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp/sku")
    _compute_fn(f"{_PREFIX}sku_performance_files")(
        cast(Any, context), "tok", MagicMock()
    )
    assert (
        mock_download.call_args.kwargs["lookback_days"]
        == analytics.tiktok_constants.PERFORMANCE_MAX_HISTORY_DAYS
    )


@patch(f"{_AN}.utils.upload_directory_to_s3", return_value="prefix")
def test_sku_performance_in_s3_asset(mock_upload) -> None:
    """The SKU S3 asset uploads the downloaded files and returns the prefix."""

    context = MagicMock()
    prefix = _compute_fn(f"{_PREFIX}sku_performance_in_s3")(
        cast(Any, context), pathlib.Path("/tmp"), MagicMock()
    )
    assert prefix == "prefix"
    mock_upload.assert_called_once()


@patch(f"{_AN}._snowflake_ops.SnowflakeOps")
def test_sku_performance_stage_and_table_asset(mock_sf_cls) -> None:
    """The SKU stage-and-table asset creates the table and stage."""

    context = MagicMock()
    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()
    result = _compute_fn(f"{_PREFIX}sku_performance_stage_and_table")(
        cast(Any, context), "prefix", snowflake, MagicMock()
    )
    assert result == (
        _CFG.tables["sku_performance"].stage,
        _CFG.tables["sku_performance"].table,
    )
    mock_sf = mock_sf_cls.return_value
    mock_sf.create_table.assert_called_once_with(
        _CFG.tables["sku_performance"].table, "sku_performance_data"
    )
    mock_sf.create_stage.assert_called_once()


@patch(f"{_AN}._snowflake_ops.SnowflakeOps")
def test_load_sku_performance_to_snowflake_asset(mock_sf_cls) -> None:
    """The SKU load asset rebuilds the table with an atomic swap."""

    context = MagicMock()
    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()
    _compute_fn(f"{_PREFIX}load_sku_performance_to_snowflake")(
        cast(Any, context), snowflake
    )
    mock_sf = mock_sf_cls.return_value
    mock_sf.merge_dated_into_table.assert_called_once()
    args, kwargs = mock_sf.merge_dated_into_table.call_args
    assert args[0] == _CFG.tables["sku_performance"].table
    assert kwargs["column_name"] == "sku_performance_data"
    assert kwargs["keys"].unique_key == "id"
    assert kwargs["keys"].date_key == "date"
    mock_sf.atomic_copy_into_table.assert_not_called()
    mock_sf.truncate_table.assert_not_called()


@patch(
    f"{_AN}._incremental.resolve_active_item_ids", return_value=["s1", "s2"]
)
@patch(f"{_AN}._analytics_download.download_sku_performance_detail")
@patch(f"{_AN}.dagster.EnvVar")
def test_sku_performance_detail_files_asset(
    mock_envvar, mock_download, mock_active
) -> None:
    """SKU detail refreshes the recently active SKUs, not the catalogue."""

    context = MagicMock()
    context.op_config = {"lookback_days": 90}
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp/sku_detail")
    result = _compute_fn(f"{_PREFIX}sku_performance_detail_files")(
        cast(Any, context), "tok", MagicMock()
    )
    assert result == pathlib.Path("/tmp/sku_detail")
    mock_active.assert_called_once()
    # The window is pinned even though the config asks for less: the load
    # merges on sku_id and one row holds the whole window, so honouring 90
    # would replace each SKU's 179 days of history with 90.
    assert (
        mock_download.call_args.kwargs["lookback_days"]
        == analytics.tiktok_constants.SKU_PERFORMANCE_DETAIL_FULL_REFRESH_LOOKBACK_DAYS
    )
    assert mock_download.call_args.kwargs["sku_ids"] == ["s1", "s2"]


@patch(
    f"{_AN}._incremental.resolve_active_item_ids", return_value=["s1", "s2"]
)
@patch(f"{_AN}._analytics_download.download_sku_performance_detail")
@patch(f"{_AN}.dagster.EnvVar")
def test_sku_detail_deliberately_passes_no_tier(
    mock_envvar, mock_download, mock_active
) -> None:
    """SKU detail is ungated, and the asymmetry with video is on purpose.

    The video gate exists because that backlog is six figures of items
    against a shared quota. A SKU backlog is bounded by catalogue size
    instead -- the largest storefront measured 102 items from 231 SKUs over
    179 days -- so a gate here would buy nothing and would exclude, not
    merely defer, whatever it rejected: an item the gate turns down is gone
    until it goes active again, and no cap headroom reaches it.

    Pinned so that a reader comparing the two builders does not "fix" the
    difference by copying the gate across.
    """

    context = MagicMock()
    context.op_config = {}
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp/sku_detail")
    _compute_fn(f"{_PREFIX}sku_performance_detail_files")(
        cast(Any, context), "tok", MagicMock()
    )
    assert mock_active.call_args.args[2].tier is None


@patch(f"{_AN}._incremental.resolve_active_item_ids", return_value=None)
@patch(f"{_AN}._analytics_download.download_sku_performance_detail")
@patch(f"{_AN}.dagster.EnvVar")
def test_sku_detail_passes_none_on_a_first_load(
    mock_envvar, mock_download, mock_active
) -> None:
    """No list history means the downloader discovers ids from the API."""

    context = MagicMock()
    context.op_config = {}
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp/sku_detail")
    _compute_fn(f"{_PREFIX}sku_performance_detail_files")(
        cast(Any, context), "tok", MagicMock()
    )
    assert mock_download.call_args.kwargs["sku_ids"] is None


@patch(f"{_AN}.utils.upload_directory_to_s3", return_value="prefix")
def test_sku_performance_detail_in_s3_asset(mock_upload) -> None:
    """The SKU detail S3 asset uploads files and returns the prefix."""

    context = MagicMock()
    prefix = _compute_fn(f"{_PREFIX}sku_performance_detail_in_s3")(
        cast(Any, context), pathlib.Path("/tmp"), MagicMock()
    )
    assert prefix == "prefix"
    mock_upload.assert_called_once()


@patch(f"{_AN}._snowflake_ops.SnowflakeOps")
def test_sku_performance_detail_stage_and_table_asset(mock_sf_cls) -> None:
    """The SKU detail stage-and-table asset creates the table and stage."""

    context = MagicMock()
    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()
    result = _compute_fn(f"{_PREFIX}sku_performance_detail_stage_and_table")(
        cast(Any, context), "prefix", snowflake, MagicMock()
    )
    assert result == (
        _CFG.tables["sku_performance_detail"].stage,
        _CFG.tables["sku_performance_detail"].table,
    )
    mock_sf = mock_sf_cls.return_value
    mock_sf.create_table.assert_called_once_with(
        _CFG.tables["sku_performance_detail"].table,
        "sku_performance_detail_data",
    )
    mock_sf.create_stage.assert_called_once()


@patch(f"{_AN}._snowflake_ops.SnowflakeOps")
def test_load_sku_performance_detail_to_snowflake_asset(mock_sf_cls) -> None:
    """The SKU detail load asset rebuilds the table with an atomic swap."""

    context = MagicMock()
    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()
    _compute_fn(f"{_PREFIX}load_sku_performance_detail_to_snowflake")(
        cast(Any, context), snowflake
    )
    mock_sf = mock_sf_cls.return_value
    mock_sf.merge_into_table.assert_called_once_with(
        _CFG.tables["sku_performance_detail"].table,
        _CFG.tables["sku_performance_detail"].stage,
        column_name="sku_performance_detail_data",
        unique_key="sku_id",
    )
    mock_sf.atomic_copy_into_table.assert_not_called()
    mock_sf.truncate_table.assert_not_called()
