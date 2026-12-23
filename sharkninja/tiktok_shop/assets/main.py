"""Dagster assets for TikTok Shop.

Every storefront's assets and jobs derive from its
:class:`~sharkninja.tiktok_shop.constants.Constants` entry: the shop's
``datasets`` tuple declares its ingestion footprint, and :func:`build_shop`
assembles the matching per-dataset pipelines from ``_transactional_assets``,
``_customer_service_assets``, ``_video_assets`` and ``_analytics_assets``.
Adding a storefront is therefore a ``constants.py`` change only;
:data:`SHOP_BUILDS` exposes every shop's build for registration in
``definitions.py`` and for tests.
"""

from __future__ import annotations

import dataclasses
from typing import Final

import dagster
from dagster import AssetsDefinition, AssetSelection
from sharkninja.common import utils as common_utils

from .. import constants as tiktok_constants
from . import (
    _analytics_assets,
    _customer_service_assets,
    _transactional_assets,
    _video_assets,
)


@dataclasses.dataclass(frozen=True)
class ShopBuild:
    """Everything one storefront registers: its assets and its jobs."""

    access_token: AssetsDefinition | None
    access_token_cx: AssetsDefinition | None
    pipelines: dict[str, _transactional_assets.Pipeline]
    video: _video_assets.VideoAssets | None
    sku: _analytics_assets.SkuAssets | None
    jobs: dict

    def all_assets(self) -> list[AssetsDefinition]:
        """Every asset of this shop, in a stable registration order."""

        assets: list[AssetsDefinition] = [
            token
            for token in (self.access_token, self.access_token_cx)
            if token is not None
        ]
        for pipeline in self.pipelines.values():
            assets.extend(pipeline)
        if self.video is not None:
            assets.extend(self.video)
        if self.sku is not None:
            assets.extend(self.sku)
        return assets


# Every dataset's pipeline builder. The CX family lives in its own module, so
# the two registries are merged here rather than one importing the other.
_PIPELINE_BUILDERS: Final = {
    **_transactional_assets.PIPELINE_BUILDERS,
    **_customer_service_assets.CX_PIPELINE_BUILDERS,
}


def build_shop(cfg: tiktok_constants.Constants) -> ShopBuild:
    """The full asset-and-job build for one storefront's footprint."""

    _validate_footprint(cfg)
    shop_label = f"{cfg.region}_{cfg.brand}"
    asset_prefix = f"{shop_label}_"

    pipelines = {
        dataset: builder(asset_prefix, cfg)
        for dataset, builder in _PIPELINE_BUILDERS.items()
        if dataset in cfg.datasets
    }
    video = (
        _video_assets.build_video_assets(cfg, asset_prefix)
        if "video_performance" in cfg.datasets
        else None
    )
    sku = (
        _analytics_assets.build_sku_assets(cfg, asset_prefix)
        if "sku_performance" in cfg.datasets
        else None
    )
    cx_datasets = set(tiktok_constants.CX_DATASETS)
    uses_cx = bool(set(cfg.datasets) & cx_datasets)
    uses_original = bool(set(cfg.datasets) - cx_datasets)
    return ShopBuild(
        access_token=(
            _transactional_assets.build_access_token(asset_prefix, cfg)
            if uses_original
            else None
        ),
        access_token_cx=(
            _transactional_assets.build_access_token(
                asset_prefix, cfg, env=cfg.env_cx, suffix="_cx"
            )
            if uses_cx
            else None
        ),
        pipelines=pipelines,
        video=video,
        sku=sku,
        jobs=_build_asset_jobs(shop_label, asset_prefix, cfg.datasets),
    )


def _build_asset_jobs(
    shop_label: str,
    asset_prefix: str,
    datasets: tuple[str, ...],
) -> dict:
    """One standardized job per dataset for a shop, keyed by dataset name.

    Every job follows ``tiktok_shop_{shop_label}_{dataset}_job``, with a
    ``_cx`` before ``_job`` for a dataset the CX app serves -- which also
    **drops the API version**, so the job matches the table it writes rather
    than the endpoint it reads. It carries the
    ``tiktok_shop/shop`` tag so a per-shop run-concurrency limit can serialize
    jobs sharing the shop's API credentials, and ``tiktok_shop/app`` so the
    CX and D2C streams can be told apart and alerted on separately.
    """

    def _job(
        dataset: str,
    ) -> (
        dagster._core.definitions.unresolved_asset_job_definition.UnresolvedAssetJobDefinition
    ):
        """One dataset's job."""

        return common_utils.define_asset_job(
            tiktok_constants.DOMAIN,
            f"{shop_label}_{tiktok_constants.job_name_end(dataset)}",
            AssetSelection.assets(
                dagster.AssetKey(f"{asset_prefix}load_{dataset}_to_snowflake")
            ).upstream(),
            extra_tags={
                "tiktok_shop/shop": shop_label,
                "tiktok_shop/app": tiktok_constants.app_label(dataset),
            },
        )

    return {dataset: _job(dataset) for dataset in datasets}


_KNOWN_DATASETS: Final = frozenset(tiktok_constants.CORE_DATASETS)


def _validate_footprint(cfg: tiktok_constants.Constants) -> None:
    """A shop's declared footprint, checked before any assets are built.

    Jobs derive from ``cfg.datasets`` while assets derive from the builders,
    so an unknown, empty, or half-paired footprint would register jobs that
    select assets that do not exist (or vice versa). Failing here keeps the
    mistake at import time with a message naming the shop.

    The pairs come from ``constants.ANALYTICS_LIST_FOR_DETAIL``, which is also
    what ``definitions`` builds the detail load sensors from, so a detail
    dataset enabled without its list cannot register a job whose only trigger
    watches an asset that does not exist.
    """

    shop = f"{cfg.region}_{cfg.brand}"
    if not cfg.datasets:
        raise ValueError(f"{shop}: datasets footprint is empty")
    unknown = set(cfg.datasets) - _KNOWN_DATASETS
    if unknown:
        raise ValueError(f"{shop}: unknown datasets {sorted(unknown)}")
    for (
        detail_dataset,
        list_dataset,
    ) in tiktok_constants.ANALYTICS_LIST_FOR_DETAIL.items():
        if (list_dataset in cfg.datasets) != (detail_dataset in cfg.datasets):
            raise ValueError(
                f"{shop}: {list_dataset} and {detail_dataset} must be "
                "enabled together"
            )


# Every storefront's build, keyed by shop label. ``definitions.py`` registers
# the assets, jobs, and schedules from here.
SHOP_BUILDS: Final = {
    f"{shop.region}_{shop.brand}": build_shop(shop)
    for shop in tiktok_constants.SHOPS
}
