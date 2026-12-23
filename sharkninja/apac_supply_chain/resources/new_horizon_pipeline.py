"""Shared helpers for New Horizon asset pipeline definitions."""

import datetime
from dataclasses import dataclass
from typing import Any

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

from dagster import AssetExecutionContext, asset
from sharkninja.apac_supply_chain.new_horizon_constant import (
    SFTP_INGESTION_CONFIGS,
)
from sharkninja.apac_supply_chain.resources.new_horizon_load import (
    LoadRunParams,
    LoadStageParams,
    run_s3_to_snowflake_stage,
)
from sharkninja.apac_supply_chain.resources.new_horizon_processed import (
    ProcessRunParams,
    ProcessStageParams,
    run_raw_to_processed_stage,
)
from sharkninja.apac_supply_chain.resources.new_horizon_raw import (
    RawRunParams,
    RawStageParams,
    run_sftp_to_s3_raw_stage,
)
from sharkninja.common import sftp


def _get_cfg(config_name: str) -> dict[str, Any]:
    for cfg in SFTP_INGESTION_CONFIGS:
        if cfg["config_name"] == config_name:
            return cfg
    raise RuntimeError(f"Missing New Horizon config: {config_name}")


def _resolve_date_folder(run_type: str, cfg: dict[str, Any]) -> str:
    if run_type != "history":
        return datetime.datetime.now().strftime("%Y%m%d%H%M%S")

    if bool(cfg.get("full_refresh", False)):
        return datetime.date.today().strftime("%Y-%m-%d")

    return datetime.date.today().strftime("%Y")


@dataclass(frozen=True)
class _PipelineSelection:
    config_name: str
    run_type: str


def _run_pipeline(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
    nh_capacity_sftp_resource: sftp.Resource,
    selection: _PipelineSelection,
) -> None:
    cfg = _get_cfg(selection.config_name)
    date_folder = _resolve_date_folder(selection.run_type, cfg)

    run_sftp_to_s3_raw_stage(
        RawStageParams(
            context=context,
            s3_resource=s3_resource,
            sftp_resource=nh_capacity_sftp_resource,
            cfg=cfg,
            run=RawRunParams(
                run_type=selection.run_type,
                date_folder=date_folder,
            ),
        )
    )
    run_raw_to_processed_stage(
        ProcessStageParams(
            context=context,
            s3_resource=s3_resource,
            cfg=cfg,
            run=ProcessRunParams(
                run_type=selection.run_type,
                date_folder=date_folder,
            ),
        )
    )
    run_s3_to_snowflake_stage(
        LoadStageParams(
            context=context,
            s3_resource=s3_resource,
            snowflake=snowflake,
            cfg=cfg,
            run=LoadRunParams(
                run_type=selection.run_type,
                date_folder=date_folder,
            ),
        )
    )


def make_new_horizon_assets(
    *,
    config_name: str,
    daily_asset_name: str,
    history_asset_name: str,
    daily_doc: str,
    history_doc: str,
):
    """Create daily and history assets for a specific New Horizon config."""

    @asset(name=daily_asset_name)
    def _daily_asset(
        context: AssetExecutionContext,
        s3_resource: s3.S3Resource,
        snowflake: SnowflakeResource,
        nh_capacity_sftp_resource: sftp.Resource,
    ) -> None:
        _run_pipeline(
            context,
            s3_resource,
            snowflake,
            nh_capacity_sftp_resource,
            _PipelineSelection(config_name=config_name, run_type="daily"),
        )

    _daily_asset.__doc__ = daily_doc

    @asset(name=history_asset_name)
    def _history_asset(
        context: AssetExecutionContext,
        s3_resource: s3.S3Resource,
        snowflake: SnowflakeResource,
        nh_capacity_sftp_resource: sftp.Resource,
    ) -> None:
        _run_pipeline(
            context,
            s3_resource,
            snowflake,
            nh_capacity_sftp_resource,
            _PipelineSelection(config_name=config_name, run_type="history"),
        )

    _history_asset.__doc__ = history_doc
    return _daily_asset, _history_asset
