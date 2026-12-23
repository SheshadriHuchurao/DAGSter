"""Tests for TMS Tooling List assets."""

import importlib
import sys
import types
from datetime import datetime
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

_ASSET_MODULE = "sharkninja.apac_supply_chain.assets.tms_tooling_list"


def _load_asset_module(
    monkeypatch: pytest.MonkeyPatch,
    configs: list[dict[str, Any]],
) -> tuple[ModuleType, dict[str, Any], dict[str, MagicMock]]:
    """Load the asset with mocked Dagster resources and stage functions."""

    fake_dagster = types.ModuleType("dagster")
    fake_dagster.AssetExecutionContext = object

    def _asset(*, name: str) -> Any:
        def _decorate(function: Any) -> Any:
            function.asset_name = name
            return function

        return _decorate

    fake_dagster.asset = _asset
    monkeypatch.setitem(sys.modules, "dagster", fake_dagster)

    fake_s3 = types.ModuleType("dagster_aws.s3")
    fake_s3.S3Resource = type("S3Resource", (), {})
    fake_aws = types.ModuleType("dagster_aws")
    fake_aws.s3 = fake_s3
    monkeypatch.setitem(sys.modules, "dagster_aws", fake_aws)
    monkeypatch.setitem(sys.modules, "dagster_aws.s3", fake_s3)

    fake_snowflake = types.ModuleType("dagster_snowflake")
    fake_snowflake.SnowflakeResource = type("SnowflakeResource", (), {})
    monkeypatch.setitem(sys.modules, "dagster_snowflake", fake_snowflake)

    fake_constants = types.ModuleType("sharkninja.apac_supply_chain.constants")
    fake_constants.TMS_TOOLING_LIST_CONFIG_NAME = "tms_tooling_list"
    fake_constants.TMS_SFTP_INGESTION_CONFIGS = configs
    apac_supply_chain = importlib.import_module("sharkninja.apac_supply_chain")
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.apac_supply_chain.constants",
        fake_constants,
    )
    monkeypatch.setattr(
        apac_supply_chain, "constants", fake_constants, raising=False
    )

    fake_sftp = types.ModuleType("sharkninja.common.sftp")
    fake_sftp.Resource = type("SftpResource", (), {})
    fake_common = types.ModuleType("sharkninja.common")
    fake_common.__path__ = []
    fake_common.sftp = fake_sftp
    monkeypatch.setitem(sys.modules, "sharkninja.common", fake_common)
    monkeypatch.setitem(sys.modules, "sharkninja.common.sftp", fake_sftp)

    stage_functions: dict[str, MagicMock] = {}
    for module_name, function_names in (
        (
            "sharkninja.apac_supply_chain.resources.new_horizon_raw",
            ("run_sftp_to_s3_raw_stage",),
        ),
        (
            "sharkninja.apac_supply_chain.resources.new_horizon_processed",
            ("run_raw_to_processed_stage",),
        ),
        (
            "sharkninja.apac_supply_chain.resources.new_horizon_load",
            ("run_s3_to_snowflake_stage",),
        ),
    ):
        fake_module = types.ModuleType(module_name)
        fake_module.RawRunParams = SimpleNamespace
        fake_module.RawStageParams = SimpleNamespace
        fake_module.ProcessRunParams = SimpleNamespace
        fake_module.ProcessStageParams = SimpleNamespace
        fake_module.LoadRunParams = SimpleNamespace
        fake_module.LoadStageParams = SimpleNamespace
        for function_name in function_names:
            stage_function = MagicMock()
            setattr(fake_module, function_name, stage_function)
            stage_functions[function_name] = stage_function
        monkeypatch.setitem(sys.modules, module_name, fake_module)

    monkeypatch.delitem(sys.modules, _ASSET_MODULE, raising=False)
    asset_module = importlib.import_module(_ASSET_MODULE)
    return asset_module, fake_constants, stage_functions


def _tms_config() -> dict[str, Any]:
    return {"config_name": "tms_tooling_list"}


def test_tms_asset_runs_all_daily_stages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Daily execution passes one config and date folder through all stages."""

    config = _tms_config()
    asset_module, _, stage_functions = _load_asset_module(
        monkeypatch, [config]
    )
    context = object()
    s3_resource = object()
    snowflake = object()
    sftp_resource = object()

    asset_module.tms_tooling_list_daily_load(
        context,
        s3_resource,
        snowflake,
        sftp_resource,
    )

    raw_params = stage_functions["run_sftp_to_s3_raw_stage"].call_args.args[0]
    processed_params = stage_functions[
        "run_raw_to_processed_stage"
    ].call_args.args[0]
    load_params = stage_functions["run_s3_to_snowflake_stage"].call_args.args[
        0
    ]
    date_folder = raw_params.run.date_folder

    assert datetime.strptime(date_folder, "%Y%m%d%H%M%S")
    assert raw_params.run.run_type == "daily"
    assert raw_params.context is context
    assert raw_params.s3_resource is s3_resource
    assert raw_params.sftp_resource is sftp_resource
    assert raw_params.cfg is config
    assert processed_params.run.run_type == "daily"
    assert processed_params.run.date_folder == date_folder
    assert processed_params.cfg is config
    assert load_params.run.run_type == "daily"
    assert load_params.run.date_folder == date_folder
    assert load_params.cfg is config
    assert load_params.snowflake is snowflake


def test_tms_asset_raises_when_config_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing TMS config fails clearly before any stage starts."""

    asset_module, constants, stage_functions = _load_asset_module(
        monkeypatch, []
    )

    with pytest.raises(
        RuntimeError,
        match=f"Missing TMS SFTP config: {constants.TMS_TOOLING_LIST_CONFIG_NAME}",
    ):
        asset_module.tms_tooling_list_daily_load(
            object(),
            object(),
            object(),
            object(),
        )

    for stage_function in stage_functions.values():
        stage_function.assert_not_called()
