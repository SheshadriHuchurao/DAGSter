"""Shared helpers for migrated_new_horizon_monthly unit tests."""

import importlib
from typing import Any

import dagster


def run_monthly_asset_ingestion_test(
    monkeypatch: Any,
    module_path: str,
    spec: dict[str, Any],
) -> tuple[dict[str, int], dict[str, object]]:
    """Runs the standard ingestion-test flow and returns call+metadata."""
    calls = {"save": 0, "load": 0}
    metadata: dict[str, object] = {}

    module = importlib.import_module(module_path)

    monkeypatch.setattr(
        module.monthly_methods,
        "load_config_with_snowflake_database",
        lambda *a, **k: (
            [
                {
                    "source_job": spec["source_job"],
                    "snowflake_database": "TEST_DB",
                    "snowflake_schema": "INGEST",
                    "snowflake_table": spec["table_name"],
                }
            ],
            "s3-folder",
        ),
    )
    monkeypatch.setattr(
        module.base,
        "read_sftp_csv_dataframe",
        lambda file_path, logger: (
            spec["input_df"]
            if spec["file_path_fragment"] in file_path
            else None
        ),
    )
    monkeypatch.setattr(
        module.base,
        "get_sftp_file_posted_timestamp",
        lambda *a, **k: "2026-02-01 00:00:00",
    )
    monkeypatch.setattr(
        module.base,
        "build_output_name",
        lambda *a, **k: spec["output_name"],
    )

    def _fake_upload(*_a, **_k) -> None:
        calls["save"] += 1
        calls["load"] += 1

    monkeypatch.setattr(
        module.base,
        "upload_dataframe_to_s3_and_load_to_snowflake",
        _fake_upload,
    )

    with dagster.build_op_context() as context:
        monkeypatch.setattr(context, "add_output_metadata", metadata.update)
        getattr(module, spec["asset_function_name"])(context)

    return calls, metadata
