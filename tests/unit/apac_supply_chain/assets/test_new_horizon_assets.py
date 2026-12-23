"""Unit tests for New Horizon asset module exports."""

import importlib
import sys
import types

import pytest


@pytest.mark.parametrize(
    "case",
    [
        (
            "sharkninja.apac_supply_chain.assets.new_horizon.nh_capacity",
            "NH_CAPACITY_CONFIG_NAME",
            "nh_capacity",
            "new_horizon_capacity_daily_load",
            "new_horizon_capacity_history_load",
        ),
        (
            "sharkninja.apac_supply_chain.assets.new_horizon.nh_exp_eta_etd",
            "NH_EXP_ETA_ETD_CONFIG_NAME",
            "nh_exp_eta_etd",
            "new_horizon_exp_eta_etd_daily_load",
            "new_horizon_exp_eta_etd_history_load",
        ),
        (
            (
                "sharkninja.apac_supply_chain.assets.new_horizon."
                "coe_global_inventory_projection_sf_version"
            ),
            "NH_COE_GLOBAL_INVENTORY_PROJECTION_CONFIG_NAME",
            "coe_global_inventory_projection",
            "new_horizon_coe_global_inventory_projection_daily_load",
            "new_horizon_coe_global_inventory_projection_history_load",
        ),
        (
            (
                "sharkninja.apac_supply_chain.assets.new_horizon."
                "coe_global_inv_proj_suggested_pos_sf_version"
            ),
            "NH_COE_GLOBAL_INV_PROJ_SUGGESTED_POS_CONFIG_NAME",
            "coe_suggested_pos",
            "new_horizon_pos_daily_load",
            "new_horizon_pos_history_load",
        ),
        (
            (
                "sharkninja.apac_supply_chain.assets.new_horizon."
                "weekly_by_market_wos_coe"
            ),
            "NH_WEEKLY_BY_MARKET_WOS_COE_CONFIG_NAME",
            "weekly_wos",
            "new_horizon_weekly_by_market_wos_coe_daily_load",
            "new_horizon_weekly_by_market_wos_coe_history_load",
        ),
        (
            (
                "sharkninja.apac_supply_chain.assets.new_horizon."
                "weekly_by_market_wos_coe_ddp"
            ),
            "NH_WEEKLY_BY_MARKET_WOS_COE_DDP_CONFIG_NAME",
            "weekly_wos_ddp",
            "new_horizon_weekly_by_market_wos_coe_ddp_daily_load",
            "new_horizon_weekly_by_market_wos_coe_ddp_history_load",
        ),
        (
            (
                "sharkninja.apac_supply_chain.assets.new_horizon."
                "coe_500_supply_plan"
            ),
            "NH_COE_500_SUPPLY_PLAN_CONFIG_NAME",
            "coe_500_supply_plan",
            "new_horizon_coe_500_supply_plan_daily_load",
            "new_horizon_coe_500_supply_plan_history_load",
        ),
        (
            (
                "sharkninja.apac_supply_chain.assets.new_horizon."
                "coe_520_allocation_recomp_vs_override_by_item"
            ),
            "NH_COE_520_ALLOCATION_RECOMP_VS_OVERRIDE_BY_ITEM_CONFIG_NAME",
            "coe_520_allocation_recomp_vs_override_by_item",
            "new_horizon_coe_520_allocation_recomp_vs_override_by_item_daily_load",
            "new_horizon_coe_520_allocation_recomp_vs_override_by_item_history_load",
        ),
        (
            (
                "sharkninja.apac_supply_chain.assets.new_horizon."
                "test_3_supplier_projections_coe"
            ),
            "NH_TEST_3_SUPPLIER_PROJECTIONS_COE_CONFIG_NAME",
            "test_3_supplier_projections_coe",
            "new_horizon_test_3_supplier_projections_coe_daily_load",
            "new_horizon_test_3_supplier_projections_coe_history_load",
        ),
        (
            (
                "sharkninja.apac_supply_chain.assets.new_horizon."
                "nh_52_week_plan_supply_ops_coe"
            ),
            "NH_52_WEEK_PLAN_SUPPLY_OPS_COE_CONFIG_NAME",
            "52_week_plan_supply_ops_coe",
            "new_horizon_52_week_plan_supply_ops_coe_daily_load",
            "new_horizon_52_week_plan_supply_ops_coe_history_load",
        ),
        (
            (
                "sharkninja.apac_supply_chain.assets.new_horizon."
                "coe_h_d_and_s_review_monthly_excess_sf_version"
            ),
            "NH_COE_H_D_AND_S_REVIEW_MONTHLY_EXCESS_SF_VERSION_CONFIG_NAME",
            "coe_h_d_and_s_review_monthly_excess_sf_version",
            "new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_daily_load",
            "new_horizon_coe_h_d_and_s_review_monthly_excess_sf_version_history_load",
        ),
    ],
)
def test_new_horizon_asset_module_exports(monkeypatch, case):
    """Each New Horizon asset module exports callable daily and history assets."""

    (
        module_name,
        config_constant,
        config_value,
        daily_attr,
        history_attr,
    ) = case

    fake_dagster = types.ModuleType("dagster")
    fake_dagster.AssetExecutionContext = object

    def _asset(*, name):
        def _decorator(fn):
            fn.__asset_name__ = name
            return fn

        return _decorator

    fake_dagster.asset = _asset
    monkeypatch.setitem(sys.modules, "dagster", fake_dagster)

    fake_constants = types.ModuleType(
        "sharkninja.apac_supply_chain.new_horizon_constant"
    )
    setattr(fake_constants, config_constant, config_value)
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.apac_supply_chain.new_horizon_constant",
        fake_constants,
    )

    fake_pipeline = types.ModuleType(
        "sharkninja.apac_supply_chain.resources.new_horizon_pipeline"
    )

    def _daily_asset(*_args, **_kwargs):
        return None

    def _history_asset(*_args, **_kwargs):
        return None

    fake_pipeline.make_new_horizon_assets = lambda **_kwargs: (
        _daily_asset,
        _history_asset,
    )
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.apac_supply_chain.resources.new_horizon_pipeline",
        fake_pipeline,
    )
    resources_package = importlib.import_module(
        "sharkninja.apac_supply_chain.resources"
    )
    monkeypatch.setattr(
        resources_package,
        "new_horizon_pipeline",
        fake_pipeline,
        raising=False,
    )

    sys.modules.pop(module_name, None)
    module = importlib.import_module(module_name)
    module = importlib.reload(module)

    assert callable(getattr(module, daily_attr))
    assert callable(getattr(module, history_attr))
