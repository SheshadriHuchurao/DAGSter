"""Unit tests for the NH_001_ITEMFILE_ABC ingestion asset."""

import pandas as pd

from tests.unit.migrated_new_horizon_monthly import test_helpers


def test_nh_001_itemfile_abc_to_snowflake_runs(monkeypatch) -> None:
    """Verifies ingestion path saves to S3 and triggers Snowflake load."""
    calls, metadata = test_helpers.run_monthly_asset_ingestion_test(
        monkeypatch=monkeypatch,
        module_path=(
            "sharkninja.migrated_new_horizon_monthly.assets."
            "nh_001_itemfile_abc"
        ),
        spec={
            "asset_function_name": "nh_001_itemfile_abc_to_snowflake",
            "source_job": "NH_001_ITEMFILE_ABC",
            "table_name": "NH_001_ITEMFILE_ABC",
            "file_path_fragment": "nh_001_itemfile_abc",
            "input_df": pd.DataFrame(
                {"ITEM_CODE": ["SKU001"], "ABC_CLASS": ["A"]}
            ),
            "output_name": "NH_001_ITEMFILE_ABC_20260101_000000.csv",
        },
    )

    assert calls["save"] == 1
    assert calls["load"] == 1
    assert metadata == {
        "total_records": 1,
        "table_name": "NH_001_ITEMFILE_ABC",
        "schema": "INGEST",
        "database_name": "TEST_DB",
    }
