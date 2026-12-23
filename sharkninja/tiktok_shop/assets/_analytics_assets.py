"""Incremental analytics pipelines for the TikTok Shop storefronts.

Two TikTok Shop analytics endpoints are ingested here for every shop whose
``datasets`` footprint includes the SKU datasets:

* ``Get Shop SKU Performance List``
  (``/analytics/202509/shop_skus/performance``) — per-SKU metrics, fetched one
  day at a time so each row maps to a single date.
* ``Get Shop SKU Performance``
  (``/analytics/202509/shop_skus/{sku_id}/performance``) — per-SKU detail at
  daily granularity, fetched one SKU at a time after discovering SKU IDs from
  the list endpoint.

Both pipelines merge into their Snowflake table rather than rebuilding it,
which is what makes asking for less than everything safe -- an overwrite would
delete every SKU a narrowed run did not refetch.
``build_sku_assets`` bundles both chains as a :class:`SkuAssets` for
``main.build_shop``, which registers them (and the matching jobs) for each
shop that declares the SKU datasets.
"""

from __future__ import annotations

import pathlib
from typing import NamedTuple, cast

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants as common_constants

from .. import _snowflake
from .. import constants as tiktok_constants
from . import _analytics_download, _incremental, _snowflake_ops, utils

_SKU_PERFORMANCE_CONFIG_SCHEMA = {
    "lookback_days": dagster.Field(
        int,
        default_value=0,
        description=(
            "Number of days of SKU performance history to fetch, ending with "
            "yesterday. 0 (default) derives the window from the newest day "
            "already in the table. Capped either way at the API's rolling "
            f"floor of {tiktok_constants.PERFORMANCE_MAX_HISTORY_DAYS} days."
        ),
    ),
}


def build_sku_performance_assets(
    cfg: tiktok_constants.Constants,
    asset_prefix: str,
) -> tuple[
    dagster.AssetsDefinition,
    dagster.AssetsDefinition,
    dagster.AssetsDefinition,
    dagster.AssetsDefinition,
]:
    """Build the SKU performance asset chain for a single shop."""

    # Dagster rejects any annotation on an asset's ``context`` parameter when
    # ``from __future__ import annotations`` makes it a string, so it is left
    # bare here while the plain download helpers take the real type.

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}sku_performance_files",
        ins={
            "access_token": dagster.AssetIn(key=f"{asset_prefix}access_token")
        },
        config_schema=_SKU_PERFORMANCE_CONFIG_SCHEMA,
    )
    def sku_performance_files(
        context, access_token: str, snowflake: SnowflakeResource
    ) -> pathlib.Path:  # type: ignore[override]
        """Per-SKU performance metrics for the days missing from Snowflake,
        downloaded from TikTok as JSON files."""

        auth = utils.ApiCredentials(
            access_token=access_token,
            app_key=cast(str, dagster.EnvVar(cfg.env.app_key).get_value()),
            app_secret=cast(
                str, dagster.EnvVar(cfg.env.app_secret).get_value()
            ),
            shop_cipher=cast(
                str, dagster.EnvVar(cfg.env.shop_cipher).get_value()
            ),
        )
        lookback_days = _incremental.resolve_list_lookback(
            context,
            snowflake,
            table_name=cfg.tables["sku_performance"].table,
            column_name="sku_performance_data",
            date_key="date",
        )
        if isinstance(getattr(context, "op_config", None), dict):
            override = int(context.op_config.get("lookback_days", 0) or 0)
            # Zero alone means "decide automatically"; any other value is
            # passed on, negatives included, so ``_validate_lookback`` still
            # rejects them.
            if override:
                # Clamped to the API's rolling floor, past which every day is
                # rejected as out of range.
                lookback_days = min(
                    override, tiktok_constants.PERFORMANCE_MAX_HISTORY_DAYS
                )
        return _analytics_download.download_sku_performance(
            context,
            auth,
            local_dir=cfg.tables["sku_performance"].local_dir,
            lookback_days=lookback_days,
        )

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}sku_performance_in_s3",
        compute_kind=common_constants.S3,
        ins={
            "sku_performance_files": dagster.AssetIn(
                key=f"{asset_prefix}sku_performance_files"
            )
        },
    )
    def sku_performance_in_s3(  # type: ignore[override]
        context,
        sku_performance_files: pathlib.Path,
        tiktok_s3_resource: s3.S3Resource,
    ) -> str:
        """SKU performance files mirrored to the shop's S3 prefix."""

        return utils.upload_directory_to_s3(
            context,
            tiktok_s3_resource,
            sku_performance_files,
            cfg.env,
            cfg.tables["sku_performance"].s3_prefix,
        )

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}sku_performance_stage_and_table",
        compute_kind=common_constants.SNOWFLAKE,
        ins={
            "sku_performance_in_s3": dagster.AssetIn(
                key=f"{asset_prefix}sku_performance_in_s3"
            )
        },
    )
    def sku_performance_stage_and_table(  # type: ignore[override]
        context,
        sku_performance_in_s3: str,
        snowflake: SnowflakeResource,
        tiktok_s3_resource: s3.S3Resource,
    ) -> tuple[str, str]:
        """Snowflake stage and table backing the SKU performance list."""

        stage_name = cfg.tables["sku_performance"].stage
        table_name = cfg.tables["sku_performance"].table
        with snowflake.get_connection() as conn:
            sf = _snowflake_ops.SnowflakeOps(context, conn)
            sf.create_table(table_name, "sku_performance_data")
            sf.create_stage(
                tiktok_s3_resource, stage_name, sku_performance_in_s3
            )
        return stage_name, table_name

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}load_sku_performance_to_snowflake",
        compute_kind=common_constants.SNOWFLAKE,
        deps=[sku_performance_stage_and_table],
    )
    def load_sku_performance_to_snowflake(  # type: ignore[override]
        context,
        snowflake: SnowflakeResource,
    ) -> None:
        """SKU performance rows merged into Snowflake by SKU and day."""

        stage_name = cfg.tables["sku_performance"].stage
        table_name = cfg.tables["sku_performance"].table
        with snowflake.get_connection() as conn:
            sf = _snowflake_ops.SnowflakeOps(context, conn)
            sf.merge_dated_into_table(
                table_name,
                stage_name,
                column_name="sku_performance_data",
                keys=_snowflake.DatedMergeKeys(
                    unique_key="id", date_key="date"
                ),
            )

    return (
        sku_performance_files,
        sku_performance_in_s3,
        sku_performance_stage_and_table,
        load_sku_performance_to_snowflake,
    )


def build_sku_performance_detail_assets(
    cfg: tiktok_constants.Constants,
    asset_prefix: str,
) -> tuple[
    dagster.AssetsDefinition,
    dagster.AssetsDefinition,
    dagster.AssetsDefinition,
    dagster.AssetsDefinition,
]:
    """Build the per-SKU performance detail asset chain for a single shop."""

    # ``context`` is bare for the same framework reason as above.

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}sku_performance_detail_files",
        ins={
            "access_token": dagster.AssetIn(key=f"{asset_prefix}access_token")
        },
    )
    def sku_performance_detail_files(
        context, access_token: str, snowflake: SnowflakeResource
    ) -> pathlib.Path:  # type: ignore[override]
        """Per-SKU performance detail for the SKUs that reported activity
        recently, downloaded from TikTok as a JSON file."""

        auth = utils.ApiCredentials(
            access_token=access_token,
            app_key=cast(str, dagster.EnvVar(cfg.env.app_key).get_value()),
            app_secret=cast(
                str, dagster.EnvVar(cfg.env.app_secret).get_value()
            ),
            shop_cipher=cast(
                str, dagster.EnvVar(cfg.env.shop_cipher).get_value()
            ),
        )
        # Fixed, deliberately not configurable: the load merges on sku_id and
        # one row carries the whole window, so a shorter window would replace
        # a SKU's longer history with less of it.
        lookback_days = (
            tiktok_constants.SKU_PERFORMANCE_DETAIL_FULL_REFRESH_LOOKBACK_DAYS
        )
        sku_ids = _incremental.resolve_active_item_ids(
            context,
            snowflake,
            _incremental.ItemSource(
                list_table=cfg.tables["sku_performance"].table,
                list_column="sku_performance_data",
                detail_table=cfg.tables["sku_performance_detail"].table,
                id_key="id",
                detail_column="sku_performance_detail_data",
                detail_id_key="sku_id",
                # No tier gate, unlike video detail: a shop's SKU catalogue is
                # small enough that the backlog needs no further narrowing.
            ),
        )
        return _analytics_download.download_sku_performance_detail(
            context,
            auth,
            local_dir=cfg.tables["sku_performance_detail"].local_dir,
            lookback_days=lookback_days,
            sku_ids=sku_ids,
        )

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}sku_performance_detail_in_s3",
        compute_kind=common_constants.S3,
        ins={
            "sku_performance_detail_files": dagster.AssetIn(
                key=f"{asset_prefix}sku_performance_detail_files"
            )
        },
    )
    def sku_performance_detail_in_s3(  # type: ignore[override]
        context,
        sku_performance_detail_files: pathlib.Path,
        tiktok_s3_resource: s3.S3Resource,
    ) -> str:
        """Per-SKU detail files mirrored to the shop's S3 prefix."""

        return utils.upload_directory_to_s3(
            context,
            tiktok_s3_resource,
            sku_performance_detail_files,
            cfg.env,
            cfg.tables["sku_performance_detail"].s3_prefix,
        )

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}sku_performance_detail_stage_and_table",
        compute_kind=common_constants.SNOWFLAKE,
        ins={
            "sku_performance_detail_in_s3": dagster.AssetIn(
                key=f"{asset_prefix}sku_performance_detail_in_s3"
            )
        },
    )
    def sku_performance_detail_stage_and_table(  # type: ignore[override]
        context,
        sku_performance_detail_in_s3: str,
        snowflake: SnowflakeResource,
        tiktok_s3_resource: s3.S3Resource,
    ) -> tuple[str, str]:
        """Snowflake stage and table backing the per-SKU detail."""

        stage_name = cfg.tables["sku_performance_detail"].stage
        table_name = cfg.tables["sku_performance_detail"].table
        with snowflake.get_connection() as conn:
            sf = _snowflake_ops.SnowflakeOps(context, conn)
            sf.create_table(table_name, "sku_performance_detail_data")
            sf.create_stage(
                tiktok_s3_resource, stage_name, sku_performance_detail_in_s3
            )
        return stage_name, table_name

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}load_sku_performance_detail_to_snowflake",
        compute_kind=common_constants.SNOWFLAKE,
        deps=[sku_performance_detail_stage_and_table],
        check_specs=[
            dagster.AssetCheckSpec(
                name="no_duplicate_sku_details",
                asset=(
                    f"{asset_prefix}load_sku_performance_detail_to_snowflake"
                ),
                description=(
                    "Verifies no duplicate SKU ids remain after the merge."
                ),
            )
        ],
    )
    def load_sku_performance_detail_to_snowflake(  # type: ignore[override]
        context,
        snowflake: SnowflakeResource,
    ) -> dagster.MaterializeResult:
        """Per-SKU performance detail rows merged into Snowflake by SKU."""

        stage_name = cfg.tables["sku_performance_detail"].stage
        table_name = cfg.tables["sku_performance_detail"].table
        with snowflake.get_connection() as conn:
            sf = _snowflake_ops.SnowflakeOps(context, conn)
            sf.merge_into_table(
                table_name,
                stage_name,
                column_name="sku_performance_detail_data",
                unique_key="sku_id",
            )
            duplicate_count = sf.count_duplicates(
                table_name,
                column_name="sku_performance_detail_data",
                unique_key="sku_id",
            )
        return dagster.MaterializeResult(
            check_results=[
                dagster.AssetCheckResult(
                    check_name="no_duplicate_sku_details",
                    passed=duplicate_count == 0,
                    metadata={"duplicate_count": duplicate_count},
                )
            ],
        )

    return (
        sku_performance_detail_files,
        sku_performance_detail_in_s3,
        sku_performance_detail_stage_and_table,
        load_sku_performance_detail_to_snowflake,
    )


class SkuAssets(NamedTuple):
    """The eight assets of a shop's SKU performance list and detail chains."""

    files: dagster.AssetsDefinition
    in_s3: dagster.AssetsDefinition
    stage_and_table: dagster.AssetsDefinition
    load: dagster.AssetsDefinition
    detail_files: dagster.AssetsDefinition
    detail_in_s3: dagster.AssetsDefinition
    detail_stage_and_table: dagster.AssetsDefinition
    detail_load: dagster.AssetsDefinition


def build_sku_assets(
    cfg: tiktok_constants.Constants,
    asset_prefix: str,
) -> SkuAssets:
    """Both SKU analytics chains (list and per-SKU detail) for one shop."""

    return SkuAssets(
        *build_sku_performance_assets(cfg, asset_prefix),
        *build_sku_performance_detail_assets(cfg, asset_prefix),
    )
