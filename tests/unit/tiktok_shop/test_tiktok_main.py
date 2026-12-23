from __future__ import annotations

import dataclasses
import pathlib
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop.assets import main as assets


def _build(shop_label: str) -> assets.ShopBuild:
    """The shop's registered build, looked up from the config registry."""

    return assets.SHOP_BUILDS[shop_label]


def _footprint_cfg(datasets: tuple) -> Any:
    return dataclasses.replace(
        tiktok_constants.NINJA_KITCHEN_IT, datasets=datasets
    )


def test_build_shop_rejects_empty_footprint() -> None:
    with pytest.raises(ValueError, match="footprint is empty"):
        assets.build_shop(_footprint_cfg(()))


def test_build_shop_rejects_unknown_dataset() -> None:
    with pytest.raises(ValueError, match="unknown datasets"):
        assets.build_shop(_footprint_cfg(("orders", "mystery")))


@pytest.mark.parametrize(
    "half",
    [
        dataset
        for pair in tiktok_constants.ANALYTICS_LIST_FOR_DETAIL.items()
        for dataset in pair
    ],
)
def test_build_shop_rejects_a_half_paired_list_and_detail(half: str) -> None:
    """Either half alone registers a job with nothing to trigger or feed it.

    A detail job without its list has a sensor watching an asset that does
    not exist; a list without its detail loads a table nothing reads.
    Driven off the pairing itself, so the messages pair is covered too.
    """

    with pytest.raises(ValueError, match="must be enabled together"):
        assets.build_shop(_footprint_cfg(("orders", half)))


def test_the_conversation_tables_carry_the_cx_suffix() -> None:
    """The table name is a contract: dbt sources are written against it.

    Both datasets are CX ones, so they take ``_CX`` and their payload column
    is derived from the table, never hand-written.
    """

    for shop in tiktok_constants.SHOPS:
        schema = f"TIKTOK_SHOP_{shop.region.upper()}_{shop.brand.upper()}"
        for dataset, stem in (
            ("conversations", "CONVERSATIONS_CX"),
            ("messages", "MESSAGES_CX"),
        ):
            table = shop.tables[dataset]
            assert table.table == f"{schema}.{stem}"
            assert table.stage == f"{schema}.{stem}_STAGE"
            assert tiktok_constants.payload_column(dataset) == (
                f"{stem.lower()}_data"
            )


def test_table_names_per_shop() -> None:
    assert (
        tiktok_constants.NINJA_KITCHEN.tables["orders"].table
        == "TIKTOK_SHOP_US_NINJA_KITCHEN.ORDERS"
    )
    assert (
        tiktok_constants.NINJA_KITCHEN.tables["products"].table
        == "TIKTOK_SHOP_US_NINJA_KITCHEN.PRODUCTS"
    )
    assert (
        tiktok_constants.NINJA_KITCHEN.tables["returns"].table
        == "TIKTOK_SHOP_US_NINJA_KITCHEN.RETURNS"
    )
    assert (
        tiktok_constants.NINJA_KITCHEN_UK.tables["orders"].table
        == "TIKTOK_SHOP_UK_NINJA_KITCHEN.ORDERS"
    )
    assert (
        tiktok_constants.NINJA_KITCHEN_UK.tables["products"].table
        == "TIKTOK_SHOP_UK_NINJA_KITCHEN.PRODUCTS"
    )
    assert (
        tiktok_constants.NINJA_KITCHEN_UK.tables["returns"].table
        == "TIKTOK_SHOP_UK_NINJA_KITCHEN.RETURNS"
    )
    assert (
        tiktok_constants.SHARK_HOME.tables["orders"].table
        == "TIKTOK_SHOP_US_SHARK_HOME.ORDERS"
    )
    assert (
        tiktok_constants.SHARK_HOME.tables["products"].table
        == "TIKTOK_SHOP_US_SHARK_HOME.PRODUCTS"
    )
    assert (
        tiktok_constants.SHARK_HOME.tables["returns"].table
        == "TIKTOK_SHOP_US_SHARK_HOME.RETURNS"
    )
    assert (
        tiktok_constants.SHARK_HOME_UK.tables["orders"].table
        == "TIKTOK_SHOP_UK_SHARK_HOME.ORDERS"
    )
    assert (
        tiktok_constants.SHARK_HOME_UK.tables["products"].table
        == "TIKTOK_SHOP_UK_SHARK_HOME.PRODUCTS"
    )
    assert (
        tiktok_constants.SHARK_HOME_UK.tables["returns"].table
        == "TIKTOK_SHOP_UK_SHARK_HOME.RETURNS"
    )


def test_table_names_and_prefixes_it_shops() -> None:
    assert (
        tiktok_constants.NINJA_KITCHEN_IT.tables["orders"].table
        == "TIKTOK_SHOP_IT_NINJA_KITCHEN.ORDERS"
    )
    assert (
        tiktok_constants.NINJA_KITCHEN_IT.tables["orders"].s3_prefix
        == "tiktok_shop/it/ninja_kitchen/orders"
    )
    assert (
        tiktok_constants.SHARK_CLEAN_IT.tables["orders"].table
        == "TIKTOK_SHOP_IT_SHARK_CLEAN.ORDERS"
    )
    assert (
        tiktok_constants.SHARK_CLEAN_IT.tables["orders"].s3_prefix
        == "tiktok_shop/it/shark_clean/orders"
    )
    assert (
        tiktok_constants.SHARK_BEAUTY_IT.tables["orders"].table
        == "TIKTOK_SHOP_IT_SHARK_BEAUTY.ORDERS"
    )
    assert (
        tiktok_constants.SHARK_BEAUTY_IT.tables["orders"].s3_prefix
        == "tiktok_shop/it/shark_beauty/orders"
    )


def test_s3_prefixes_per_shop() -> None:
    assert (
        tiktok_constants.NINJA_KITCHEN.tables["orders"].s3_prefix
        == "tiktok_shop/us/ninja_kitchen/orders"
    )
    assert (
        tiktok_constants.NINJA_KITCHEN.tables["products"].s3_prefix
        == "tiktok_shop/us/ninja_kitchen/products"
    )
    assert (
        tiktok_constants.NINJA_KITCHEN_UK.tables["orders"].s3_prefix
        == "tiktok_shop/uk/ninja_kitchen/orders"
    )
    assert (
        tiktok_constants.NINJA_KITCHEN_UK.tables["products"].s3_prefix
        == "tiktok_shop/uk/ninja_kitchen/products"
    )
    assert (
        tiktok_constants.SHARK_HOME.tables["orders"].s3_prefix
        == "tiktok_shop/us/shark_home/orders"
    )
    assert (
        tiktok_constants.SHARK_HOME.tables["products"].s3_prefix
        == "tiktok_shop/us/shark_home/products"
    )
    assert (
        tiktok_constants.SHARK_HOME_UK.tables["orders"].s3_prefix
        == "tiktok_shop/uk/shark_home/orders"
    )
    assert (
        tiktok_constants.SHARK_HOME_UK.tables["products"].s3_prefix
        == "tiktok_shop/uk/shark_home/products"
    )
    assert (
        tiktok_constants.SHARK_HOME_UK.tables["returns"].s3_prefix
        == "tiktok_shop/uk/shark_home/returns"
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets.utils.refresh_access_token",
    return_value="tok",
)
def test_access_token_asset(mock_refresh) -> None:
    context = MagicMock()
    compute_fn: Any = _build(
        "us_ninja_kitchen"
    ).access_token.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    token = compute_fn(cast(Any, context))
    assert token == "tok"
    mock_refresh.assert_called_once_with(
        context, tiktok_constants.NINJA_KITCHEN.env
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets.utils.refresh_access_token",
    return_value="tok",
)
def test_shark_home_access_token_asset(mock_refresh) -> None:
    context = MagicMock()
    compute_fn: Any = (  # type: ignore[union-attr]
        _build("us_shark_home").access_token.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    token = compute_fn(cast(Any, context))
    assert token == "tok"
    mock_refresh.assert_called_once_with(
        context, assets.tiktok_constants.SHARK_HOME.env
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets.utils.refresh_access_token",
    return_value="cx-tok",
)
def test_cx_access_token_asset_refreshes_against_the_cx_app(
    mock_refresh: MagicMock,
) -> None:
    """The CX token asset must refresh against ``env_cx``, never ``env``.

    A token is only valid for the app that issued it. If the ``env=cfg.env_cx``
    on this asset were dropped it would refresh a token for the *original* app
    while the download signs with CX credentials -- a pair TikTok rejects at
    runtime, not at definition load. Nothing else in the suite executes this
    asset, so without this test that swap is silent.
    """

    context = MagicMock()
    compute_fn: Any = _build(
        "us_ninja_kitchen"
    ).access_token_cx.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    token = compute_fn(cast(Any, context))

    assert token == "cx-tok"
    mock_refresh.assert_called_once_with(
        context, tiktok_constants.NINJA_KITCHEN.env_cx
    )
    # The two apps' credential sets must not be confused for one another.
    assert (
        tiktok_constants.NINJA_KITCHEN.env_cx
        != tiktok_constants.NINJA_KITCHEN.env
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._transactional_download.download_orders"
)
@patch("sharkninja.tiktok_shop.assets._transactional_assets.EnvVar")
def test_order_files_asset(mock_envvar, mock_download, mock_sf_cls) -> None:
    context = MagicMock()
    context.op_config = {"lookback_days": 0}
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp")
    mock_sf_cls.return_value.latest_epoch_second.return_value = None
    compute_fn: Any = (
        _build("us_ninja_kitchen")
        .pipelines["orders"]
        .files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    result = compute_fn(cast(Any, context), "tok", MagicMock())
    assert result == pathlib.Path("/tmp")
    assert mock_download.called


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._transactional_download.download_products"
)
@patch("sharkninja.tiktok_shop.assets._transactional_assets.EnvVar")
def test_product_files_asset(mock_envvar, mock_download) -> None:
    context = MagicMock()
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp")
    compute_fn: Any = (
        _build("us_ninja_kitchen")
        .pipelines["products"]
        .files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    result = compute_fn(cast(Any, context), "tok")
    assert result == pathlib.Path("/tmp")
    assert mock_download.called


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._transactional_download.download_returns"
)
@patch("sharkninja.tiktok_shop.assets._transactional_assets.EnvVar")
def test_ninja_kitchen_uk_return_files_asset(
    mock_envvar, mock_download, mock_sf_cls
) -> None:
    """Returns now take the Snowflake resource, as orders do.

    The window is derived from the table's watermark, so the asset reads
    Snowflake before downloading; ``None`` here is the empty-table case.
    """

    context = MagicMock()
    context.op_config = {"lookback_days": 0}
    mock_envvar.return_value.get_value.return_value = "val"
    mock_download.return_value = pathlib.Path("/tmp")
    mock_sf_cls.return_value.latest_epoch_second.return_value = None
    compute_fn: Any = (
        _build("uk_ninja_kitchen")
        .pipelines["returns"]
        .files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )  # type: ignore[union-attr]
    result = compute_fn(cast(Any, context), "tok", MagicMock())
    assert result == pathlib.Path("/tmp")
    assert mock_download.called


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets.utils.upload_directory_to_s3",
    return_value="prefix",
)
def test_orders_in_s3_asset(mock_upload) -> None:
    context = MagicMock()
    compute_fn: Any = (
        _build("us_ninja_kitchen")
        .pipelines["orders"]
        .in_s3.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    prefix = compute_fn(cast(Any, context), pathlib.Path("/tmp"), MagicMock())
    assert prefix == "prefix"
    mock_upload.assert_called_once()


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets.utils.upload_directory_to_s3",
    return_value="prefix",
)
def test_products_in_s3_asset(mock_upload) -> None:
    context = MagicMock()
    compute_fn: Any = (
        _build("us_ninja_kitchen")
        .pipelines["products"]
        .in_s3.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    prefix = compute_fn(cast(Any, context), pathlib.Path("/tmp"), MagicMock())
    assert prefix == "prefix"
    mock_upload.assert_called_once()


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets.utils.upload_directory_to_s3",
    return_value="prefix",
)
def test_shark_home_uk_returns_in_s3_asset(mock_upload) -> None:
    context = MagicMock()
    tiktok_s3_resource = MagicMock()
    compute_fn: Any = (
        _build("uk_shark_home")
        .pipelines["returns"]
        .in_s3.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )  # type: ignore[union-attr]
    prefix = compute_fn(
        cast(Any, context), pathlib.Path("/tmp"), tiktok_s3_resource
    )
    assert prefix == "prefix"
    mock_upload.assert_called_once_with(
        context,
        tiktok_s3_resource,
        pathlib.Path("/tmp"),
        assets.tiktok_constants.SHARK_HOME_UK.env,
        assets.tiktok_constants.SHARK_HOME_UK.tables["returns"].s3_prefix,
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets.utils.upload_directory_to_s3",
    return_value="prefix",
)
def test_shark_home_orders_in_s3_asset(mock_upload) -> None:
    context = MagicMock()
    tiktok_s3_resource = MagicMock()
    compute_fn: Any = (
        _build("us_shark_home")
        .pipelines["orders"]
        .in_s3.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )  # type: ignore[union-attr]
    prefix = compute_fn(
        cast(Any, context), pathlib.Path("/tmp"), tiktok_s3_resource
    )
    assert prefix == "prefix"
    mock_upload.assert_called_once_with(
        context,
        tiktok_s3_resource,
        pathlib.Path("/tmp"),
        assets.tiktok_constants.SHARK_HOME.env,
        assets.tiktok_constants.SHARK_HOME.tables["orders"].s3_prefix,
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets.utils.upload_directory_to_s3",
    return_value="prefix",
)
def test_shark_home_products_in_s3_asset(mock_upload) -> None:
    context = MagicMock()
    tiktok_s3_resource = MagicMock()
    compute_fn: Any = (
        _build("us_shark_home")
        .pipelines["products"]
        .in_s3.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )  # type: ignore[union-attr]
    prefix = compute_fn(
        cast(Any, context), pathlib.Path("/tmp"), tiktok_s3_resource
    )
    assert prefix == "prefix"
    mock_upload.assert_called_once_with(
        context,
        tiktok_s3_resource,
        pathlib.Path("/tmp"),
        assets.tiktok_constants.SHARK_HOME.env,
        assets.tiktok_constants.SHARK_HOME.tables["products"].s3_prefix,
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
def test_snowflake_stage_and_table_asset(mock_sf_cls) -> None:
    context = MagicMock()
    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = (
        _build("us_ninja_kitchen")
        .pipelines["orders"]
        .stage_and_table.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    tiktok_s3_resource = MagicMock()
    result = compute_fn(  # type: ignore[call-arg]
        cast(Any, context), "prefix", snowflake, tiktok_s3_resource
    )
    assert result == (
        tiktok_constants.NINJA_KITCHEN.tables["orders"].stage,
        tiktok_constants.NINJA_KITCHEN.tables["orders"].table,
    )
    mock_sf = mock_sf_cls.return_value
    mock_sf.create_table.assert_called_once_with(
        tiktok_constants.NINJA_KITCHEN.tables["orders"].table,
        "order_data",
    )
    mock_sf.create_stage.assert_called_once_with(
        tiktok_s3_resource,
        tiktok_constants.NINJA_KITCHEN.tables["orders"].stage,
        "prefix",
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
def test_snowflake_product_stage_and_table_asset(mock_sf_cls) -> None:
    context = MagicMock()
    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = (
        _build("us_ninja_kitchen")
        .pipelines["products"]
        .stage_and_table.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    tiktok_s3_resource = MagicMock()
    result = compute_fn(  # type: ignore[call-arg]
        cast(Any, context), "prefix", snowflake, tiktok_s3_resource
    )
    assert result == (
        tiktok_constants.NINJA_KITCHEN.tables["products"].stage,
        tiktok_constants.NINJA_KITCHEN.tables["products"].table,
    )
    mock_sf = mock_sf_cls.return_value
    mock_sf.create_table.assert_called_once_with(
        tiktok_constants.NINJA_KITCHEN.tables["products"].table,
        "product_data",
    )
    mock_sf.create_stage.assert_called_once_with(
        tiktok_s3_resource,
        tiktok_constants.NINJA_KITCHEN.tables["products"].stage,
        "prefix",
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
def test_shark_home_uk_snowflake_return_stage_and_table_asset(
    mock_sf_cls,
) -> None:
    context = MagicMock()
    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = (
        _build("uk_shark_home")
        .pipelines["returns"]
        .stage_and_table.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )  # type: ignore[union-attr]
    tiktok_s3_resource = MagicMock()
    result = compute_fn(  # type: ignore[call-arg]
        cast(Any, context), "prefix", snowflake, tiktok_s3_resource
    )
    assert result == (
        assets.tiktok_constants.SHARK_HOME_UK.tables["returns"].stage,
        assets.tiktok_constants.SHARK_HOME_UK.tables["returns"].table,
    )
    mock_sf = mock_sf_cls.return_value
    mock_sf.create_table.assert_called_once_with(
        assets.tiktok_constants.SHARK_HOME_UK.tables["returns"].table,
        "return_data",
    )
    mock_sf.create_stage.assert_called_once_with(
        tiktok_s3_resource,
        assets.tiktok_constants.SHARK_HOME_UK.tables["returns"].stage,
        "prefix",
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
def test_shark_home_snowflake_stage_and_table_asset(
    mock_sf_cls,
) -> None:
    context = MagicMock()
    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = (
        _build("us_shark_home")
        .pipelines["orders"]
        .stage_and_table.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )  # type: ignore[union-attr]
    tiktok_s3_resource = MagicMock()
    result = compute_fn(  # type: ignore[call-arg]
        cast(Any, context), "prefix", snowflake, tiktok_s3_resource
    )
    assert result == (
        assets.tiktok_constants.SHARK_HOME.tables["orders"].stage,
        assets.tiktok_constants.SHARK_HOME.tables["orders"].table,
    )
    mock_sf = mock_sf_cls.return_value
    mock_sf.create_table.assert_called_once_with(
        assets.tiktok_constants.SHARK_HOME.tables["orders"].table,
        "order_data",
    )
    mock_sf.create_stage.assert_called_once_with(
        tiktok_s3_resource,
        assets.tiktok_constants.SHARK_HOME.tables["orders"].stage,
        "prefix",
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
def test_shark_home_snowflake_product_stage_and_table_asset(
    mock_sf_cls,
) -> None:
    context = MagicMock()
    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = (
        _build("us_shark_home")
        .pipelines["products"]
        .stage_and_table.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )  # type: ignore[union-attr]
    tiktok_s3_resource = MagicMock()
    result = compute_fn(  # type: ignore[call-arg]
        cast(Any, context), "prefix", snowflake, tiktok_s3_resource
    )
    assert result == (
        assets.tiktok_constants.SHARK_HOME.tables["products"].stage,
        assets.tiktok_constants.SHARK_HOME.tables["products"].table,
    )
    mock_sf = mock_sf_cls.return_value
    mock_sf.create_table.assert_called_once_with(
        assets.tiktok_constants.SHARK_HOME.tables["products"].table,
        "product_data",
    )
    mock_sf.create_stage.assert_called_once_with(
        tiktok_s3_resource,
        assets.tiktok_constants.SHARK_HOME.tables["products"].stage,
        "prefix",
    )


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
def test_load_orders_to_snowflake_asset(mock_sf_cls) -> None:
    """The staged window is merged; rebuilding would discard the rest."""

    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = (
        _build("us_ninja_kitchen")
        .pipelines["orders"]
        .load.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    context = MagicMock()
    compute_fn(cast(Any, context), snowflake)
    mock_sf = mock_sf_cls.return_value
    mock_sf.merge_into_table.assert_called_once_with(
        tiktok_constants.NINJA_KITCHEN.tables["orders"].table,
        tiktok_constants.NINJA_KITCHEN.tables["orders"].stage,
        column_name="order_data",
        unique_key="id",
    )
    mock_sf.count_duplicates.assert_called_once_with(
        tiktok_constants.NINJA_KITCHEN.tables["orders"].table,
        column_name="order_data",
        unique_key="id",
    )
    mock_sf.truncate_table.assert_not_called()
    mock_sf.atomic_copy_into_table.assert_not_called()


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
def test_load_products_to_snowflake_asset(mock_sf_cls) -> None:
    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = (
        _build("us_ninja_kitchen")
        .pipelines["products"]
        .load.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    context = MagicMock()
    compute_fn(cast(Any, context), snowflake)
    mock_sf = mock_sf_cls.return_value
    mock_sf.atomic_copy_into_table.assert_called_once_with(
        tiktok_constants.NINJA_KITCHEN.tables["products"].table,
        tiktok_constants.NINJA_KITCHEN.tables["products"].stage,
        column_name="product_data",
        unique_key="id",
    )
    mock_sf.count_duplicates.assert_called_once_with(
        tiktok_constants.NINJA_KITCHEN.tables["products"].table,
        column_name="product_data",
        unique_key="id",
    )
    mock_sf.truncate_table.assert_not_called()


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
def test_load_returns_to_snowflake_asset(mock_sf_cls) -> None:
    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = (
        _build("uk_ninja_kitchen")
        .pipelines["returns"]
        .load.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )  # type: ignore[union-attr]
    context = MagicMock()
    compute_fn(cast(Any, context), snowflake)
    mock_sf = mock_sf_cls.return_value
    mock_sf.merge_into_table.assert_called_once_with(
        assets.tiktok_constants.NINJA_KITCHEN_UK.tables["returns"].table,
        assets.tiktok_constants.NINJA_KITCHEN_UK.tables["returns"].stage,
        column_name="return_data",
        unique_key="return_id",
    )
    mock_sf.count_duplicates.assert_called_once_with(
        assets.tiktok_constants.NINJA_KITCHEN_UK.tables["returns"].table,
        column_name="return_data",
        unique_key="return_id",
    )
    mock_sf.truncate_table.assert_not_called()
    mock_sf.atomic_copy_into_table.assert_not_called()


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
def test_us_shark_beauty_load_orders_merges(mock_sf_cls) -> None:
    """Every shop's orders load merges, not only the first one registered."""

    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = (
        _build("us_shark_beauty")
        .pipelines["orders"]
        .load.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    context = MagicMock()
    compute_fn(cast(Any, context), snowflake)
    mock_sf = mock_sf_cls.return_value
    mock_sf.merge_into_table.assert_called_once_with(
        tiktok_constants.SHARK_BEAUTY_US.tables["orders"].table,
        tiktok_constants.SHARK_BEAUTY_US.tables["orders"].stage,
        column_name="order_data",
        unique_key="id",
    )
    mock_sf.truncate_table.assert_not_called()
    mock_sf.atomic_copy_into_table.assert_not_called()


@patch(
    "sharkninja.tiktok_shop.assets._transactional_assets._snowflake_ops.SnowflakeOps"
)
def test_us_shark_beauty_load_returns_merges(
    mock_sf_cls,
) -> None:
    """Every shop's returns load merges, not only the first one registered."""

    snowflake = MagicMock()
    conn = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = conn
    compute_fn: Any = (
        _build("us_shark_beauty")
        .pipelines["returns"]
        .load.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )
    context = MagicMock()
    compute_fn(cast(Any, context), snowflake)
    mock_sf = mock_sf_cls.return_value
    mock_sf.merge_into_table.assert_called_once_with(
        tiktok_constants.SHARK_BEAUTY_US.tables["returns"].table,
        tiktok_constants.SHARK_BEAUTY_US.tables["returns"].stage,
        column_name="return_data",
        unique_key="return_id",
    )
    mock_sf.truncate_table.assert_not_called()
    mock_sf.atomic_copy_into_table.assert_not_called()
