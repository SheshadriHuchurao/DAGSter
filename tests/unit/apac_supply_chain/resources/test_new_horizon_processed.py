"""Unit tests for new_horizon_processed stage module."""

# pylint: disable=duplicate-code

import gzip
import importlib
import io
import os
import sys
import tempfile
import types
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pandas as pd


@dataclass(frozen=True)
class _FileFormatParams:
    context: object
    connection: object
    parse_format: str
    skip_format: str


def _stub_dagster_and_common_constants(monkeypatch):
    fake_dagster = types.ModuleType("dagster")
    fake_dagster.AssetExecutionContext = object
    monkeypatch.setitem(sys.modules, "dagster", fake_dagster)

    fake_common_constants = types.ModuleType("sharkninja.common.constants")
    fake_common_constants.BUCKET = "unit-test-bucket"
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.common.constants",
        fake_common_constants,
    )

    fake_common = types.ModuleType("sharkninja.common")
    fake_common.constants = fake_common_constants
    monkeypatch.setitem(sys.modules, "sharkninja.common", fake_common)


def _stub_resource_utils(monkeypatch):
    fake_utils = types.ModuleType(
        "sharkninja.apac_supply_chain.resources.utils"
    )
    fake_utils.FileFormatParams = _FileFormatParams
    fake_utils.create_file_formats = MagicMock()
    fake_utils.get_s3_csv_files_with_timestamps = MagicMock()
    fake_utils.set_database_and_schema = MagicMock()
    fake_utils.clean_dataframe = MagicMock(
        side_effect=lambda df, *_args, **_kwargs: df
    )
    fake_utils.get_processed_csv_files_from_s3 = MagicMock()
    fake_utils.parse_bytes_to_dataframe = MagicMock()
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.apac_supply_chain.resources.utils",
        fake_utils,
    )


def _load_module(monkeypatch):
    _stub_dagster_and_common_constants(monkeypatch)
    _stub_resource_utils(monkeypatch)

    sys.modules.pop(
        "sharkninja.apac_supply_chain.resources.new_horizon_processed", None
    )
    module = importlib.import_module(
        "sharkninja.apac_supply_chain.resources.new_horizon_processed"
    )
    return importlib.reload(module)


def _ctx():
    context = MagicMock()
    context.log = MagicMock()
    return context


def test_run_raw_to_processed_stage_no_raw_files(monkeypatch):
    """Logs no-op when no raw files are found under the daily prefix."""

    module = _load_module(monkeypatch)
    context = _ctx()

    client = MagicMock()
    client.get_paginator.return_value.paginate.return_value = [
        {"Contents": []}
    ]
    s3_resource = MagicMock()
    s3_resource.get_client.return_value = client

    cfg = {
        "config_name": "cfg",
        "daily_raw_s3_base_path": "raw/daily",
        "daily_s3_base_path": "processed/daily",
    }

    module.run_raw_to_processed_stage(
        module.ProcessStageParams(
            context=context,
            s3_resource=s3_resource,
            cfg=cfg,
            run=module.ProcessRunParams(
                run_type="daily", date_folder="2026-06-18"
            ),
        )
    )

    context.log.info.assert_any_call(
        "New Horizon Framework | [cfg] No raw files found"
    )


def test_run_raw_to_processed_stage_uploads_csv(monkeypatch):
    """Uploads processed CSV when unpivot is disabled."""

    module = _load_module(monkeypatch)
    context = _ctx()

    raw_bytes = gzip.compress(b"a,b\n1,2\n")
    body = io.BytesIO(raw_bytes)

    client = MagicMock()
    client.get_paginator.return_value.paginate.return_value = [
        {"Contents": [{"Key": "raw/daily/2026-06-18/sample.gz"}]}
    ]
    client.get_object.return_value = {"Body": body}

    s3_resource = MagicMock()
    s3_resource.get_client.return_value = client

    module.parse_bytes_to_dataframe.return_value = pd.DataFrame(
        {"sku": ["A"], "qty": [1]}
    )

    cfg = {
        "config_name": "cfg",
        "daily_raw_s3_base_path": "raw/daily",
        "daily_s3_base_path": "processed/daily",
        "unpivot_enabled": False,
        "selected_output_columns": ["sku"],
    }

    module.run_raw_to_processed_stage(
        module.ProcessStageParams(
            context=context,
            s3_resource=s3_resource,
            cfg=cfg,
            run=module.ProcessRunParams(
                run_type="daily", date_folder="2026-06-18"
            ),
        )
    )

    client.put_object.assert_called_once()


def test_filter_configured_columns_logs_missing(monkeypatch):
    """Test that _filter_configured_columns logs warnings for missing columns."""
    module = _load_module(monkeypatch)
    context = _ctx()
    df = pd.DataFrame({"sku": ["A"], "qty": [1]})

    out = module.filter_configured_columns(
        df,
        context,
        {
            "config_name": "cfg",
            "selected_output_columns": ["sku", "missing_col"],
        },
    )

    assert list(out.columns) == ["sku"]
    assert context.log.warning.called


def test_filter_configured_columns_fills_missing_with_nulls(monkeypatch):
    """Adds missing configured columns as null when null-fill is enabled."""

    module = _load_module(monkeypatch)
    context = _ctx()
    df = pd.DataFrame({"sku": ["A"]})

    out = module.filter_configured_columns(
        df,
        context,
        {
            "config_name": "cfg",
            "selected_output_columns": ["sku", "missing_col"],
            "fill_missing_selected_output_columns": True,
        },
    )

    assert list(out.columns) == ["sku", "missing_col"]
    assert out.loc[0, "missing_col"] is pd.NA


def test_parse_raw_bytes_to_dataframe_uses_csv_on_bad_lines(monkeypatch):
    """Test that _parse_raw_bytes_to_dataframe passes csv_on_bad_lines config."""
    module = _load_module(monkeypatch)
    context = _ctx()
    module.parse_bytes_to_dataframe.return_value = pd.DataFrame({"a": [1]})

    module.parse_raw_bytes_to_dataframe(
        b"a\n1\n",
        "f.csv",
        context,
        {"config_name": "cfg", "csv_on_bad_lines": "skip"},
    )

    kwargs = module.parse_bytes_to_dataframe.call_args.kwargs
    assert kwargs["csv_read_kwargs"] == {"on_bad_lines": "skip"}


def test_parse_raw_bytes_to_dataframe_uses_excel_skiprows(monkeypatch):
    """Uses the configured number of leading Excel rows to skip."""
    module = _load_module(monkeypatch)
    context = _ctx()
    module.parse_bytes_to_dataframe.return_value = pd.DataFrame({"a": [1]})

    module.parse_raw_bytes_to_dataframe(
        b"workbook",
        "tooling.xlsx",
        context,
        {"config_name": "tms_tooling_list", "excel_skiprows": 4},
    )

    kwargs = module.parse_bytes_to_dataframe.call_args.kwargs
    assert kwargs["excel_read_kwargs"] == {"skiprows": 4}


def test_parse_raw_bytes_to_dataframe_uses_tab_delimiter(monkeypatch):
    """Uses tab delimiter when configured explicitly."""

    module = _load_module(monkeypatch)
    context = _ctx()
    module.parse_bytes_to_dataframe.return_value = pd.DataFrame({"a": [1]})

    module.parse_raw_bytes_to_dataframe(
        b"col1\tcol2\n1\t2\n",
        "f.csv",
        context,
        {"config_name": "cfg", "input_csv_delimiter": "tab"},
    )

    kwargs = module.parse_bytes_to_dataframe.call_args.kwargs
    assert kwargs["csv_read_kwargs"] == {"sep": "\t"}


def test_parse_raw_bytes_to_dataframe_uses_literal_tab_delimiter(monkeypatch):
    """Uses a literal tab character when provided by config resolution."""

    module = _load_module(monkeypatch)
    context = _ctx()
    module.parse_bytes_to_dataframe.return_value = pd.DataFrame({"a": [1]})

    module.parse_raw_bytes_to_dataframe(
        b"col1\tcol2\n1\t2\n",
        "f.csv",
        context,
        {"config_name": "cfg", "input_csv_delimiter": "\t"},
    )

    kwargs = module.parse_bytes_to_dataframe.call_args.kwargs
    assert kwargs["csv_read_kwargs"] == {"sep": "\t"}


def test_parse_raw_bytes_to_dataframe_auto_detects_tab(monkeypatch):
    """Auto-detects tab delimiter from the first non-empty line."""

    module = _load_module(monkeypatch)
    context = _ctx()
    module.parse_bytes_to_dataframe.return_value = pd.DataFrame({"a": [1]})

    module.parse_raw_bytes_to_dataframe(
        b"col1\tcol2\n1\t2\n",
        "f.csv",
        context,
        {"config_name": "cfg", "input_csv_delimiter": "auto"},
    )

    kwargs = module.parse_bytes_to_dataframe.call_args.kwargs
    assert kwargs["csv_read_kwargs"] == {"sep": "\t"}


def test_parse_raw_bytes_to_dataframe_auto_detects_tab_inside_zip(monkeypatch):
    """Auto-detects tab delimiter from a tab-delimited CSV stored in a ZIP."""

    module = _load_module(monkeypatch)
    context = _ctx()
    module.parse_bytes_to_dataframe.return_value = pd.DataFrame({"a": [1]})

    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(
        zip_buffer, mode="w", compression=zipfile.ZIP_DEFLATED
    ) as archive:
        archive.writestr("sample.csv", "col1\tcol2\n1\t2\n")

    module.parse_raw_bytes_to_dataframe(
        zip_buffer.getvalue(),
        "f.zip",
        context,
        {"config_name": "cfg", "input_csv_delimiter": "auto"},
    )

    kwargs = module.parse_bytes_to_dataframe.call_args.kwargs
    assert kwargs["csv_read_kwargs"] == {"sep": "\t"}


def test_write_unpivoted_csv_batches_without_date_columns(monkeypatch):
    """Test that _write_unpivoted_csv_batches handles DataFrames with no date columns."""
    module = _load_module(monkeypatch)
    context = _ctx()
    df = pd.DataFrame({"sku": ["A"], "qty": [1]})

    fd, tmp_path = tempfile.mkstemp(prefix="nh_processed_test_", suffix=".csv")
    os.close(fd)
    try:
        written = module.write_unpivoted_csv_batches(
            df,
            context,
            tmp_path,
            target_rows_per_batch=10,
        )
        assert written == 0
        assert os.path.exists(tmp_path)
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)


def test_limit_history_pending_raw_keys_applies_limit(monkeypatch):
    """Test that _limit_history_pending_raw_keys applies file limit correctly."""
    module = _load_module(monkeypatch)
    context = _ctx()
    limited = module.limit_history_pending_raw_keys(
        context,
        {
            "config_name": "cfg",
            "history_max_files_per_run": 1,
        },
        module.ProcessRunParams(run_type="history", date_folder="2026"),
        False,
        ["b.gz", "a.gz"],
    )
    assert limited == ["a.gz"]


def test_get_pending_raw_keys_full_refresh_skips_processed_lookup(monkeypatch):
    """Test that _get_pending_raw_keys skips processed lookup during full refresh."""
    module = _load_module(monkeypatch)
    context = _ctx()
    module.get_processed_csv_files_from_s3.reset_mock()

    monkeypatch.setattr(module, "_list_raw_gz_keys", lambda *_: ["raw/a.gz"])
    params = module.ProcessStageParams(
        context=context,
        s3_resource=MagicMock(),
        cfg={"full_refresh": True, "config_name": "cfg"},
        run=module.ProcessRunParams(run_type="history", date_folder="2026"),
    )

    has_raw, full_refresh, pending = module.get_pending_raw_keys(
        params,
        "raw/history/2026",
        "processed/history",
    )

    assert has_raw is True
    assert full_refresh is True
    assert pending == ["raw/a.gz"]
    module.get_processed_csv_files_from_s3.assert_not_called()


def test_get_pending_raw_keys_applies_history_start_date(monkeypatch):
    """Filters raw keys by history_start_date before pending-key selection."""

    module = _load_module(monkeypatch)
    context = _ctx()
    module.get_processed_csv_files_from_s3.reset_mock()

    monkeypatch.setattr(
        module,
        "_list_raw_gz_keys",
        lambda *_: [
            ("raw/a.gz", datetime(2026, 6, 10, tzinfo=timezone.utc)),
            ("raw/b.gz", datetime(2026, 6, 12, tzinfo=timezone.utc)),
        ],
    )
    params = module.ProcessStageParams(
        context=context,
        s3_resource=MagicMock(),
        cfg={
            "full_refresh": True,
            "config_name": "cfg",
            "history_start_date": "2026-06-11",
        },
        run=module.ProcessRunParams(run_type="history", date_folder="2026"),
    )

    has_raw, full_refresh, pending = module.get_pending_raw_keys(
        params,
        "raw/history/2026",
        "processed/history",
    )

    assert has_raw is True
    assert full_refresh is True
    assert pending == ["raw/b.gz"]


def test_get_pending_raw_keys_does_not_refilter_history_by_s3_weekday(
    monkeypatch,
):
    """Keeps history raw files even when their S3 write timestamp is not Monday."""

    module = _load_module(monkeypatch)

    monkeypatch.setattr(
        module,
        "_list_raw_gz_keys",
        lambda *_: [
            ("raw/a.gz", datetime(2026, 7, 14, tzinfo=timezone.utc)),
        ],
    )
    params = module.ProcessStageParams(
        context=_ctx(),
        s3_resource=MagicMock(),
        cfg={
            "full_refresh": True,
            "config_name": "cfg",
            "history_and_incremental_allowed_weekdays": [0],
        },
        run=module.ProcessRunParams(run_type="history", date_folder="2026"),
    )

    has_raw, full_refresh, pending = module.get_pending_raw_keys(
        params,
        "raw/history/2026-07-14",
        "processed/history/2026-07-14",
    )

    assert has_raw is True
    assert full_refresh is True
    assert pending == ["raw/a.gz"]


def test_process_one_raw_file_memory_error_fallback(monkeypatch):
    """Test that _process_one_raw_file falls back to batched unpivot on MemoryError."""
    module = _load_module(monkeypatch)
    context = _ctx()

    raw_bytes = gzip.compress(b"sku,1_1_24\nA,10\n")
    body = io.BytesIO(raw_bytes)
    client = MagicMock()
    client.get_object.return_value = {"Body": body}
    s3_resource = MagicMock()
    s3_resource.get_client.return_value = client

    df = pd.DataFrame({"sku": ["A"], "1_1_24": [10]})
    module.parse_bytes_to_dataframe.return_value = df

    monkeypatch.setattr(
        module,
        "clean_dataframe",
        lambda in_df, _name, **_kwargs: in_df,
    )
    upload_mock = MagicMock(side_effect=[MemoryError(), None])
    monkeypatch.setattr(module, "_upload_unpivoted_dataframe", upload_mock)

    params = module.ProcessStageParams(
        context=context,
        s3_resource=s3_resource,
        cfg={
            "config_name": "cfg",
            "unpivot_batch_size_rows": 10,
        },
        run=module.ProcessRunParams(run_type="history", date_folder="2026"),
    )

    module.process_one_raw_file(
        params,
        "raw/history/2026/sample.gz",
        "processed/history/2026",
        True,
        100,
    )

    assert upload_mock.call_count == 2


def test_run_raw_to_processed_stage_logs_error_on_file_failure(monkeypatch):
    """Test that run_raw_to_processed_stage logs errors when file processing fails."""
    module = _load_module(monkeypatch)
    context = _ctx()

    monkeypatch.setattr(
        module,
        "get_pending_raw_keys",
        lambda *_: (True, False, ["raw/daily/2026/sample.gz"]),
    )
    monkeypatch.setattr(
        module,
        "process_one_raw_file",
        MagicMock(side_effect=ValueError("boom")),
    )

    params = module.ProcessStageParams(
        context=context,
        s3_resource=MagicMock(),
        cfg={
            "config_name": "cfg",
            "daily_raw_s3_base_path": "raw/daily",
            "daily_s3_base_path": "processed/daily",
        },
        run=module.ProcessRunParams(
            run_type="daily", date_folder="2026-06-18"
        ),
    )

    module.run_raw_to_processed_stage(params)
    assert context.log.error.called
