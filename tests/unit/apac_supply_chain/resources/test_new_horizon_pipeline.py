"""Unit tests for new_horizon_pipeline module."""

import datetime as real_datetime
import importlib
import sys
import types
from dataclasses import dataclass
from typing import Any
from unittest.mock import MagicMock

import pytest
from _pytest.monkeypatch import MonkeyPatch


class _FakeDate(real_datetime.date):
    @classmethod
    def today(cls):
        return cls(2026, 6, 19)


class _FakeDateTime(real_datetime.datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 6, 19, 2, 1, 3, tzinfo=tz)


@dataclass(frozen=True)
class _RunParams:
    run_type: str
    date_folder: str


@dataclass(frozen=True)
class _RawStageParams:
    context: object
    s3_resource: object
    sftp_resource: object
    cfg: dict[str, Any]
    run: _RunParams


@dataclass(frozen=True)
class _ProcessedStageParams:
    context: object
    s3_resource: object
    cfg: dict[str, Any]
    run: _RunParams


@dataclass(frozen=True)
class _LoadStageParams:
    context: object
    s3_resource: object
    snowflake: object
    cfg: dict[str, Any]
    run: _RunParams


def _stub_dagster_modules(monkeypatch: MonkeyPatch) -> None:
    fake_dagster: Any = types.ModuleType("dagster")
    fake_dagster.AssetExecutionContext = object

    def _asset(*, name):
        def _decorator(fn):
            fn.__asset_name__ = name
            return fn

        return _decorator

    fake_dagster.asset = _asset
    monkeypatch.setitem(sys.modules, "dagster", fake_dagster)

    fake_s3: Any = types.ModuleType("dagster_aws.s3")
    fake_s3.S3Resource = object
    fake_dagster_aws: Any = types.ModuleType("dagster_aws")
    fake_dagster_aws.s3 = fake_s3
    monkeypatch.setitem(sys.modules, "dagster_aws", fake_dagster_aws)
    monkeypatch.setitem(sys.modules, "dagster_aws.s3", fake_s3)

    fake_snowflake: Any = types.ModuleType("dagster_snowflake")
    fake_snowflake.SnowflakeResource = object
    monkeypatch.setitem(sys.modules, "dagster_snowflake", fake_snowflake)


def _stub_stage_modules(monkeypatch: MonkeyPatch) -> None:
    fake_raw: Any = types.ModuleType(
        "sharkninja.apac_supply_chain.resources.new_horizon_raw"
    )
    fake_raw.RawRunParams = _RunParams
    fake_raw.RawStageParams = _RawStageParams
    fake_raw.run_sftp_to_s3_raw_stage = MagicMock()
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.apac_supply_chain.resources.new_horizon_raw",
        fake_raw,
    )

    fake_processed: Any = types.ModuleType(
        "sharkninja.apac_supply_chain.resources.new_horizon_processed"
    )
    fake_processed.ProcessRunParams = _RunParams
    fake_processed.ProcessStageParams = _ProcessedStageParams
    fake_processed.run_raw_to_processed_stage = MagicMock()
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.apac_supply_chain.resources.new_horizon_processed",
        fake_processed,
    )

    fake_load: Any = types.ModuleType(
        "sharkninja.apac_supply_chain.resources.new_horizon_load"
    )
    fake_load.LoadRunParams = _RunParams
    fake_load.LoadStageParams = _LoadStageParams
    fake_load.run_s3_to_snowflake_stage = MagicMock()
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.apac_supply_chain.resources.new_horizon_load",
        fake_load,
    )


def _load_module(
    monkeypatch: MonkeyPatch,
    configs: list[dict[str, Any]] | None = None,
) -> types.ModuleType:
    if configs is None:
        configs = [{"config_name": "target", "marker": "chosen"}]

    _stub_dagster_modules(monkeypatch)
    _stub_stage_modules(monkeypatch)

    fake_constants: Any = types.ModuleType(
        "sharkninja.apac_supply_chain.new_horizon_constant"
    )
    fake_constants.SFTP_INGESTION_CONFIGS = configs
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.apac_supply_chain.new_horizon_constant",
        fake_constants,
    )

    fake_common_sftp: Any = types.ModuleType("sharkninja.common.sftp")
    fake_common_sftp.Resource = object
    fake_common: Any = types.ModuleType("sharkninja.common")
    fake_common.sftp = fake_common_sftp
    monkeypatch.setitem(sys.modules, "sharkninja.common", fake_common)
    monkeypatch.setitem(
        sys.modules, "sharkninja.common.sftp", fake_common_sftp
    )

    module_name = "sharkninja.apac_supply_chain.resources.new_horizon_pipeline"
    sys.modules.pop(module_name, None)
    mod = importlib.import_module(module_name)
    return importlib.reload(mod)


def test_get_cfg_returns_matching_config(monkeypatch):
    """Returns the matching config for the supplied name."""

    mod = _load_module(
        monkeypatch,
        configs=[{"config_name": "other"}, {"config_name": "target", "x": 1}],
    )

    cfg = getattr(mod, "_get_cfg")("target")

    assert cfg["config_name"] == "target"
    assert cfg["x"] == 1


def test_get_cfg_raises_when_missing(monkeypatch):
    """Raises when the requested config is not present."""

    mod = _load_module(monkeypatch, configs=[{"config_name": "other"}])

    with pytest.raises(
        RuntimeError, match="Missing New Horizon config: target"
    ):
        getattr(mod, "_get_cfg")("target")


@pytest.mark.parametrize(
    "run_type,full_refresh,expected_date_folder",
    [
        ("daily", False, "20260619020103"),
        ("history", False, "2026"),
        ("history", True, "2026-06-19"),
    ],
)
def test_resolve_date_folder(
    monkeypatch,
    run_type,
    full_refresh,
    expected_date_folder,
):
    """Resolves date folder format by run type and full-refresh setting."""

    mod = _load_module(monkeypatch)
    monkeypatch.setattr(mod.datetime, "datetime", _FakeDateTime)
    monkeypatch.setattr(mod.datetime, "date", _FakeDate)

    date_folder = getattr(mod, "_resolve_date_folder")(
        run_type,
        {"full_refresh": full_refresh},
    )

    assert date_folder == expected_date_folder


def test_run_pipeline_calls_three_stage_functions(monkeypatch):
    """Invokes all three stages with a daily pipeline selection."""

    mod = _load_module(monkeypatch)
    monkeypatch.setattr(mod.datetime, "datetime", _FakeDateTime)
    monkeypatch.setattr(mod.datetime, "date", _FakeDate)

    context = MagicMock()
    s3_resource = MagicMock()
    snowflake = MagicMock()
    sftp_resource = MagicMock()

    getattr(mod, "_run_pipeline")(
        context,
        s3_resource,
        snowflake,
        sftp_resource,
        getattr(mod, "_PipelineSelection")(
            config_name="target", run_type="daily"
        ),
    )

    raw_params = mod.run_sftp_to_s3_raw_stage.call_args.args[0]
    assert raw_params.context is context
    assert raw_params.s3_resource is s3_resource
    assert raw_params.sftp_resource is sftp_resource
    assert raw_params.cfg["config_name"] == "target"
    assert raw_params.run.run_type == "daily"
    assert raw_params.run.date_folder == "20260619020103"

    processed_params = mod.run_raw_to_processed_stage.call_args.args[0]
    assert processed_params.context is context
    assert processed_params.s3_resource is s3_resource
    assert processed_params.cfg["config_name"] == "target"
    assert processed_params.run.run_type == "daily"
    assert processed_params.run.date_folder == "20260619020103"

    load_params = mod.run_s3_to_snowflake_stage.call_args.args[0]
    assert load_params.context is context
    assert load_params.s3_resource is s3_resource
    assert load_params.snowflake is snowflake
    assert load_params.cfg["config_name"] == "target"
    assert load_params.run.run_type == "daily"
    assert load_params.run.date_folder == "20260619020103"


def test_run_pipeline_history_full_refresh_uses_run_date_folder(monkeypatch):
    """Uses run date folder for history when full_refresh is enabled."""

    mod = _load_module(
        monkeypatch,
        configs=[
            {
                "config_name": "target",
                "marker": "chosen",
                "full_refresh": True,
            }
        ],
    )
    monkeypatch.setattr(mod.datetime, "date", _FakeDate)

    context = MagicMock()
    s3_resource = MagicMock()
    snowflake = MagicMock()
    sftp_resource = MagicMock()

    getattr(mod, "_run_pipeline")(
        context,
        s3_resource,
        snowflake,
        sftp_resource,
        getattr(mod, "_PipelineSelection")(
            config_name="target", run_type="history"
        ),
    )

    raw_params = mod.run_sftp_to_s3_raw_stage.call_args.args[0]
    processed_params = mod.run_raw_to_processed_stage.call_args.args[0]
    load_params = mod.run_s3_to_snowflake_stage.call_args.args[0]

    assert raw_params.run.date_folder == "2026-06-19"
    assert processed_params.run.date_folder == "2026-06-19"
    assert load_params.run.date_folder == "2026-06-19"


def test_make_new_horizon_assets_sets_docstrings_and_delegates(monkeypatch):
    """Builds daily/history assets and delegates both to the runner."""

    mod = _load_module(monkeypatch)
    run_pipeline = MagicMock()
    monkeypatch.setattr(mod, "_run_pipeline", run_pipeline)

    daily_asset, history_asset = mod.make_new_horizon_assets(
        config_name="target",
        daily_asset_name="daily_name",
        history_asset_name="history_name",
        daily_doc="daily doc",
        history_doc="history doc",
    )

    assert daily_asset.__doc__ == "daily doc"
    assert history_asset.__doc__ == "history doc"

    context = MagicMock()
    s3_resource = MagicMock()
    snowflake = MagicMock()
    sftp_resource = MagicMock()

    daily_asset(context, s3_resource, snowflake, sftp_resource)
    first_call = run_pipeline.call_args_list[0]
    selection_1 = first_call.args[4]
    assert selection_1.config_name == "target"
    assert selection_1.run_type == "daily"

    history_asset(context, s3_resource, snowflake, sftp_resource)
    second_call = run_pipeline.call_args_list[1]
    selection_2 = second_call.args[4]
    assert selection_2.config_name == "target"
    assert selection_2.run_type == "history"
