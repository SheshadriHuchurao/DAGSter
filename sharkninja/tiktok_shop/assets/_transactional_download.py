"""Download helpers for the TikTok Shop transactional datasets.

Orders and returns are windowed: they resume from the newest ``update_time``
their own Snowflake table holds, via :func:`_update_time_window_body`. Products
take no window -- the endpoint serves the whole catalogue and the load rebuilds
the table from it. They live apart from :mod:`utils`, which holds the shared
pagination engine they all drive, to keep it within its line budget.
"""

from __future__ import annotations

import datetime
import pathlib

import dagster

from . import utils


def download_orders(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    shop_id: str,
    *,
    local_dir: str,
    lookback_days: int = 0,
) -> pathlib.Path:
    """Call the orders API and save JSON files locally.

    When ``lookback_days`` is 0, all orders are fetched (full load).
    Otherwise only orders updated within the window are fetched.
    """
    body = _update_time_window_body(context, "orders", lookback_days)
    uri = "https://open-api.tiktokglobalshop.com/order/202309/orders/search"
    params = utils.DownloadParams(
        uri=uri,
        item_field="orders",
        file_prefix="orders",
        extra_query={
            "version": "202309",
            "shop_id": shop_id,
            "shop_cipher": auth.shop_cipher,
            "page_size": "100",
            # This endpoint honours the sort, and it is a nicety only:
            # ascending order pushes a record updated mid-walk toward pages
            # not yet read. The frozen ``update_time_lt`` is what makes the
            # resume safe -- see :func:`_update_time_window_body`.
            "sort_field": "update_time",
            "sort_order": "ASC",
        },
        body=body if body else {},
    )
    output_dir = pathlib.Path(local_dir)
    utils.clear_json_files(output_dir)
    return utils.download_paginated_data(
        context,
        auth=auth,
        params=params,
        output_dir=output_dir,
    )


def download_returns(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    shop_id: str,
    *,
    local_dir: str,
    lookback_days: int = 0,
) -> pathlib.Path:
    """Call the returns API and save JSON files locally.

    When ``lookback_days`` is 0, all returns are fetched (full load).
    Otherwise only returns updated within the window are fetched.
    """
    body = _update_time_window_body(context, "returns", lookback_days)
    uri = "https://open-api.tiktokglobalshop.com/return_refund/202309/returns/search"
    params = utils.DownloadParams(
        uri=uri,
        item_field="return_orders",
        alternate_item_fields=("returns", "return_list"),
        file_prefix="returns",
        extra_query={
            "version": "202309",
            "shop_id": shop_id,
            "shop_cipher": auth.shop_cipher,
            "page_size": "50",
            # Requested but not honoured: this endpoint answers with several
            # internally-sorted sub-runs concatenated rather than one
            # ascending run. Harmless -- the frozen ``update_time_lt``, not
            # the ordering, is what makes the walk gap-free.
            "sort_field": "update_time",
            "sort_order": "ASC",
        },
        body=body if body else {},
    )
    output_dir = pathlib.Path(local_dir)
    utils.clear_json_files(output_dir)
    return utils.download_paginated_data(
        context,
        auth=auth,
        params=params,
        output_dir=output_dir,
    )


def download_products(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    *,
    local_dir: str,
) -> pathlib.Path:
    """Call the products API and save JSON files locally."""
    uri = (
        "https://open-api.tiktokglobalshop.com/product/202309/products/search"
    )
    params = utils.DownloadParams(
        uri=uri,
        item_field="products",
        file_prefix="products",
        extra_query={
            "shop_cipher": auth.shop_cipher,
            "page_size": "100",
            "category_version": "v2",
        },
        body={},
    )
    output_dir = pathlib.Path(local_dir)
    utils.clear_json_files(output_dir)
    return utils.download_paginated_data(
        context,
        auth=auth,
        params=params,
        output_dir=output_dir,
    )


def _update_time_window_body(
    context: dagster.AssetExecutionContext, entity: str, lookback_days: int
) -> dict[str, object]:
    """The ``update_time`` filter body for an orders/returns search.

    A positive ``lookback_days`` yields that incremental window; zero yields
    the full history. Either way ``update_time_lt`` is frozen at walk start,
    so the result set cannot shift mid-pagination whatever order the pages
    arrive in. That freeze, not the sort, is what makes the resume gap-free:
    a record updated mid-walk falls past the bound and into the next run's
    window, which starts at the table's ``MAX(update_time)``.
    """
    now = datetime.datetime.now(datetime.timezone.utc)
    update_time_lt = int(now.timestamp())
    if lookback_days > 0:
        update_time_ge = int(
            (now - datetime.timedelta(days=lookback_days)).timestamp()
        )
        context.log.info(
            "Fetching %s updated in last %s days (ge=%s, lt=%s)",
            entity,
            lookback_days,
            update_time_ge,
            update_time_lt,
        )
        return {
            "update_time_ge": update_time_ge,
            "update_time_lt": update_time_lt,
        }
    context.log.info(
        "Fetching all %s (full load, frozen at lt=%s)", entity, update_time_lt
    )
    return {"update_time_ge": 1, "update_time_lt": update_time_lt}
