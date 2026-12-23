"""Video performance Dagster asset definitions for TikTok Shop."""

from __future__ import annotations

import pathlib
from typing import NamedTuple, cast

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants as common_constants

from .. import _snowflake
from .. import constants as tiktok_constants
from . import (
    _analytics_download,
    _id_fetcher,
    _incremental,
    _snowflake_ops,
    _video_detail,
    utils,
)


class VideoAssets(NamedTuple):
    """The eight assets of a shop's video list and detail pipelines."""

    files: dagster.AssetsDefinition
    detail_files: dagster.AssetsDefinition
    in_s3: dagster.AssetsDefinition
    detail_in_s3: dagster.AssetsDefinition
    stage_and_table: dagster.AssetsDefinition
    detail_stage_and_table: dagster.AssetsDefinition
    load: dagster.AssetsDefinition
    detail_load: dagster.AssetsDefinition


def build_video_assets(
    cfg: tiktok_constants.Constants,
    asset_prefix: str,
) -> VideoAssets:
    """Build video performance asset definitions."""

    # Dagster rejects any annotation on an asset's ``context`` parameter when
    # ``from __future__ import annotations`` makes it a string, so it is left
    # bare here while the plain helpers below take the real type.

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}video_performance_files",
        ins={
            "access_token": dagster.AssetIn(key=f"{asset_prefix}access_token")
        },
    )
    def video_performance_files(
        context, access_token: str, snowflake: SnowflakeResource
    ) -> pathlib.Path:  # type: ignore[override]
        """Video performance list records for the days missing from Snowflake,
        downloaded from TikTok as one JSON file set per day."""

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
        return _analytics_download.download_video_performance(
            context,
            auth,
            local_dir=cfg.tables["video_performance"].local_dir,
            lookback_days=_incremental.resolve_list_lookback(
                context,
                snowflake,
                table_name=cfg.tables["video_performance"].table,
                column_name="video_performance_data",
                date_key="date",
            ),
        )

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}video_performance_detail_files",
        ins={
            "access_token": dagster.AssetIn(key=f"{asset_prefix}access_token"),
        },
    )
    def video_performance_detail_files(
        context,
        access_token: str,
        snowflake: SnowflakeResource,
    ) -> pathlib.Path:  # type: ignore[override]
        """Per-video performance detail for the videos that reported activity
        recently, downloaded from TikTok as a single JSON file."""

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
        video_ids = _incremental.resolve_active_item_ids(
            context,
            snowflake,
            _incremental.ItemSource(
                list_table=cfg.tables["video_performance"].table,
                list_column="video_performance_data",
                detail_table=cfg.tables["video_performance_detail"].table,
                id_key="id",
                detail_column="video_performance_detail_data",
                detail_id_key="video_id",
                # Nightly detail is reserved for videos that sold or drew real
                # traffic; the rest are dormant and left to a slower cadence.
                tier=_snowflake.TierGate(
                    views_key="views",
                    gmv_key="gmv:amount",
                    min_views=tiktok_constants.VIDEO_DETAIL_TIER_MIN_VIEWS,
                    window_days=tiktok_constants.VIDEO_DETAIL_TIER_WINDOW_DAYS,
                ),
            ),
        )
        if video_ids is None:
            video_ids = _id_fetcher.cap_discovered_ids(
                context, _id_fetcher.fetch_video_ids(context, auth), "video"
            )
        return _video_detail.download_video_performance_detail(
            context,
            auth,
            video_ids,
            local_dir=cfg.tables["video_performance_detail"].local_dir,
            lookback_days=(
                tiktok_constants.VIDEO_PERFORMANCE_DETAIL_FULL_REFRESH_LOOKBACK_DAYS
            ),
        )

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=(f"{asset_prefix}video_performance_in_s3"),
        compute_kind=common_constants.S3,
        ins={
            "video_performance_files": dagster.AssetIn(
                key=(f"{asset_prefix}" "video_performance_files")
            )
        },
    )
    def video_performance_in_s3(  # type: ignore[override]
        context,
        video_performance_files: pathlib.Path,
        tiktok_s3_resource: s3.S3Resource,
    ) -> str:
        """Video performance list files mirrored to the shop's S3 prefix."""

        return utils.upload_directory_to_s3(
            context,
            tiktok_s3_resource,
            video_performance_files,
            cfg.env,
            cfg.tables["video_performance"].s3_prefix,
        )

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=(f"{asset_prefix}" "video_performance_detail_in_s3"),
        compute_kind=common_constants.S3,
        ins={
            "video_performance_detail_files": dagster.AssetIn(
                key=(f"{asset_prefix}" "video_performance_detail_files")
            )
        },
    )
    def video_performance_detail_in_s3(  # type: ignore[override]
        context,
        video_performance_detail_files: pathlib.Path,
        tiktok_s3_resource: s3.S3Resource,
    ) -> str:
        """Per-video detail files mirrored to the shop's S3 prefix."""

        return utils.upload_directory_to_s3(
            context,
            tiktok_s3_resource,
            video_performance_detail_files,
            cfg.env,
            cfg.tables["video_performance_detail"].s3_prefix,
        )

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=(f"{asset_prefix}" "snowflake_video_performance_stage_and_table"),
        compute_kind=common_constants.SNOWFLAKE,
        ins={
            "video_performance_in_s3": dagster.AssetIn(
                key=(f"{asset_prefix}" "video_performance_in_s3")
            )
        },
    )
    def snowflake_video_performance_stage_and_table(  # type: ignore[override]
        context,
        video_performance_in_s3: str,
        snowflake: SnowflakeResource,
        tiktok_s3_resource: s3.S3Resource,
    ) -> tuple[str, str]:
        """Snowflake stage and table backing the video performance list."""

        stage_name = cfg.tables["video_performance"].stage
        table_name = cfg.tables["video_performance"].table
        with snowflake.get_connection() as conn:
            sf = _snowflake_ops.SnowflakeOps(context, conn)
            sf.create_table(table_name, "video_performance_data")
            sf.create_stage(
                tiktok_s3_resource, stage_name, video_performance_in_s3
            )
        return stage_name, table_name

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=(
            f"{asset_prefix}"
            "snowflake_video_performance_detail"
            "_stage_and_table"
        ),
        compute_kind=common_constants.SNOWFLAKE,
        ins={
            "video_performance_detail_in_s3": dagster.AssetIn(
                key=(f"{asset_prefix}" "video_performance_detail_in_s3")
            )
        },
    )
    def snowflake_video_performance_detail_stage_and_table(  # type: ignore[override]
        context,
        video_performance_detail_in_s3: str,
        snowflake: SnowflakeResource,
        tiktok_s3_resource: s3.S3Resource,
    ) -> tuple[str, str]:
        """Snowflake stage and table backing the per-video detail."""

        stage_name = cfg.tables["video_performance_detail"].stage
        table_name = cfg.tables["video_performance_detail"].table
        with snowflake.get_connection() as conn:
            sf = _snowflake_ops.SnowflakeOps(context, conn)
            sf.create_table(table_name, "video_performance_detail_data")
            sf.create_stage(
                tiktok_s3_resource,
                stage_name,
                video_performance_detail_in_s3,
            )
        return stage_name, table_name

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=(f"{asset_prefix}" "load_video_performance_to_snowflake"),
        compute_kind=common_constants.SNOWFLAKE,
        deps=[snowflake_video_performance_stage_and_table],
    )
    def load_video_performance_to_snowflake(  # type: ignore[override]
        context,
        snowflake: SnowflakeResource,
    ) -> None:
        """Video performance list rows merged into Snowflake by video and day."""

        stage_name = cfg.tables["video_performance"].stage
        table_name = cfg.tables["video_performance"].table
        with snowflake.get_connection() as conn:
            sf = _snowflake_ops.SnowflakeOps(context, conn)
            sf.merge_dated_into_table(
                table_name,
                stage_name,
                column_name="video_performance_data",
                keys=_snowflake.DatedMergeKeys(
                    unique_key="id", date_key="date"
                ),
            )

    @dagster.asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=(f"{asset_prefix}" "load_video_performance_detail_to_snowflake"),
        compute_kind=common_constants.SNOWFLAKE,
        deps=[snowflake_video_performance_detail_stage_and_table],
        check_specs=[
            dagster.AssetCheckSpec(
                name="no_duplicate_video_details",
                asset=(
                    f"{asset_prefix}"
                    "load_video_performance_detail_to_snowflake"
                ),
                description=(
                    "Verifies no duplicate video ids remain after the merge."
                ),
            )
        ],
    )
    def load_video_performance_detail_to_snowflake(  # type: ignore[override]
        context,
        snowflake: SnowflakeResource,
    ) -> dagster.MaterializeResult:
        """Per-video performance detail rows merged into Snowflake by video."""

        stage_name = cfg.tables["video_performance_detail"].stage
        table_name = cfg.tables["video_performance_detail"].table
        with snowflake.get_connection() as conn:
            sf = _snowflake_ops.SnowflakeOps(context, conn)
            sf.merge_into_table(
                table_name,
                stage_name,
                column_name="video_performance_detail_data",
                unique_key="video_id",
            )
            duplicate_count = sf.count_duplicates(
                table_name,
                column_name="video_performance_detail_data",
                unique_key="video_id",
            )
        return dagster.MaterializeResult(
            check_results=[
                dagster.AssetCheckResult(
                    check_name="no_duplicate_video_details",
                    passed=duplicate_count == 0,
                    metadata={"duplicate_count": duplicate_count},
                )
            ],
        )

    return VideoAssets(
        video_performance_files,
        video_performance_detail_files,
        video_performance_in_s3,
        video_performance_detail_in_s3,
        snowflake_video_performance_stage_and_table,
        snowflake_video_performance_detail_stage_and_table,
        load_video_performance_to_snowflake,
        load_video_performance_detail_to_snowflake,
    )
