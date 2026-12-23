"""Unit tests for the NH_PROJECT_CODE_BY_SKU ingestion asset."""

import pandas as pd

from tests.unit.migrated_new_horizon_monthly import test_helpers


def test_nh_project_code_by_sku_to_snowflake_runs(monkeypatch) -> None:
    """Verifies ingestion path saves to S3 and triggers Snowflake load."""
    calls, metadata = test_helpers.run_monthly_asset_ingestion_test(
        monkeypatch=monkeypatch,
        module_path=(
            "sharkninja.migrated_new_horizon_monthly.assets."
            "nh_project_code_by_sku"
        ),
        spec={
            "asset_function_name": "nh_project_code_by_sku_to_snowflake",
            "source_job": "NH_PROJECT_CODE_BY_SKU",
            "table_name": "NH_PROJECT_CODE_BY_SKU",
            "file_path_fragment": "nh_project_code_by_sku",
            "input_df": pd.DataFrame(
                {"PROJECT_CODE": ["PROJ1"], "SKU": ["SKU001"]}
            ),
            "output_name": "NH_PROJECT_CODE_BY_SKU_20260101_000000.csv",
        },
    )

    assert calls["save"] == 1
    assert calls["load"] == 1
    assert metadata == {
        "total_records": 1,
        "table_name": "NH_PROJECT_CODE_BY_SKU",
        "schema": "INGEST",
        "database_name": "TEST_DB",
    }
