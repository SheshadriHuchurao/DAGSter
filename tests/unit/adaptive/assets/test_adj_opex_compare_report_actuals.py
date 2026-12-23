"""Unit tests for sharkninja.adaptive.assets.adj_opex_compare_report."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

import dagster
from sharkninja.adaptive import _constants as adaptive_constants
from sharkninja.adaptive.assets import (
    adj_opex_compare_report_actuals as asset_mod,
)


# pylint: disable=R0801
def _ctx_with_resources(partition_key: str = "2025-03-15-00:01", **resources):
    """Build AssetExecutionContext with exactly the given resources."""
    return dagster.build_asset_context(
        partition_key=partition_key,
        resources=resources,
    )


def test_step_assets_call_run_adaptive_report_with_correct_stop_after(
    monkeypatch: pytest.MonkeyPatch,
):
    """Step assets should call run_adaptive_report with correct stop_after values."""
    ctx = _ctx_with_resources(chrome_driver_resource=object())

    calls = []

    def _fake_run(*, req_report, context, chrome_driver, stop_after=None):
        # Validate kw-only call shape used by assets
        calls.append(
            {
                "req_report": req_report,
                "context": context,
                "chrome_driver": chrome_driver,
                "stop_after": stop_after,
            }
        )

    monkeypatch.setattr(
        asset_mod.adaptive_report, "run_adaptive_report", _fake_run
    )
    monkeypatch.setattr(
        asset_mod.adaptive_report, "delete_existing_report_file", lambda: None
    )

    asset_mod.opex_actual_adaptive_login(ctx)
    asset_mod.opex_actual_open_report(ctx)
    asset_mod.opex_actual_set_filters(ctx)

    assert [c["stop_after"] for c in calls] == [
        "login",
        "open_report",
        "set_filters",
    ]
    for c in calls:
        assert c["context"] is ctx
        assert c["chrome_driver"] is ctx.resources.chrome_driver_resource
        # Request object should have required fields
        assert hasattr(c["req_report"], "report_name")
        assert hasattr(c["req_report"], "level_value")
        assert hasattr(c["req_report"], "version_1")
        assert hasattr(c["req_report"], "version_2")


def test_adaptive_downloaded_report_file_returns_path(
    monkeypatch: pytest.MonkeyPatch,
):
    """Final step should return the downloaded Path when stop_after is None."""
    ctx = _ctx_with_resources(chrome_driver_resource=object())

    monkeypatch.setattr(
        asset_mod.adaptive_report, "delete_existing_report_file", lambda: None
    )

    def _fake_run(*, req_report, context, chrome_driver, stop_after=None):
        _ = (req_report, context, chrome_driver)
        if stop_after == "run_download":
            return Path("/tmp/fake.xlsx")
        return None

    monkeypatch.setattr(
        asset_mod.adaptive_report, "run_adaptive_report", _fake_run
    )

    out = asset_mod.opex_actual_download_report_file(ctx)
    assert out == Path("/tmp/fake.xlsx")


def test_adj_opex_compare_month_reg_gzipped_happy_path(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """Asset should read excel and write a gzipped csv."""
    ctx = _ctx_with_resources()

    # Upstream-provided xlsx
    xlsx_path = (
        tmp_path / "Adj__OpEx_Comparison_Retrieve_(By_Month_&_Geo).xlsx"
    )
    xlsx_path.write_bytes(b"fake-xlsx")

    monkeypatch.setattr(
        asset_mod.adaptive_report, "delete_existing_report_file", lambda: None
    )

    df = pd.DataFrame(
        {
            "Versions": ["v1"],
            "Levels": ["L1"],
            "Cost_Center": ["CC"],
            "Jan_2023": [1],
        }
    )
    monkeypatch.setattr(asset_mod.pd, "read_excel", lambda *_a, **_k: df)

    calls: dict[str, object] = {}

    def _fake_to_csv(*args, **kwargs):
        # pandas DataFrame.to_csv(self, path_or_buf, *args, **kwargs)
        path_or_buf = args[1] if len(args) > 1 else kwargs.get("path_or_buf")
        calls["path"] = path_or_buf
        calls["compression"] = kwargs.get("compression")
        calls["index"] = kwargs.get("index", False)

    monkeypatch.setattr(pd.DataFrame, "to_csv", _fake_to_csv, raising=False)

    out = asset_mod.opex_actual_month_reg_gzipped(
        ctx, download_file_path=xlsx_path
    )

    assert isinstance(out, Path)
    assert out.suffixes[-2:] == [".csv", ".gz"]
    assert calls["compression"] == "gzip"
    assert calls["index"] is False
    assert str(calls["path"]) == str(out)


def test_assets_exposed():
    """Ensure the module exposes the expected asset handles."""
    assert hasattr(asset_mod, "opex_actual_adaptive_login")
    assert hasattr(asset_mod, "opex_actual_open_report")
    assert hasattr(asset_mod, "opex_actual_set_filters")
    assert hasattr(asset_mod, "opex_actual_download_report_file")

    assert hasattr(asset_mod, "opex_actual_month_reg_gzipped")
    assert hasattr(asset_mod, "copy_opex_actual_s3_bucket")
    assert hasattr(asset_mod, "load_opex_actual_snowflake")


def test_partitions_def_shared():
    """Ensure partitions definition is present."""
    assert adaptive_constants.PARTITIONS_DEF is not None


def test_dataset_def_name():
    """Ensure dataset definition resolves expected dataset/table name."""
    expected = "adj_open_comp_reg_mon_rpt_actuals"
    ds = asset_mod.DATA_SET_DEF

    candidates = [
        str(getattr(ds, "data_set_name", "")),
        str(getattr(getattr(ds, "data_set_name", None), "value", "")),
        str(ds),
        repr(ds),
    ]
    blob = " | ".join(candidates)
    assert (
        expected in blob.lower()
    ), f"Expected {expected!r} to appear in: {blob}"


def test_copy_adj_opex_comp_report_s3_bucket_uploads(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    """copy_adj_opex_comp_report_s3_bucket should call upload_file_to_s3."""
    fake_s3_resource = object()
    ctx = _ctx_with_resources()

    gzip_path = tmp_path / "file.csv.gz"
    gzip_path.write_text("x", encoding="utf-8")

    monkeypatch.setattr(
        asset_mod.partition_utils,
        "build_partition_def",
        lambda *_a, **_k: "partdef",
    )

    captured: dict[str, object] = {}

    def _fake_upload(s3_resource, partition_def, path):
        captured["s3_resource"] = s3_resource
        captured["partition_def"] = partition_def
        captured["path"] = path

    monkeypatch.setattr(asset_mod.utils, "upload_file_to_s3", _fake_upload)

    asset_mod.copy_opex_actual_s3_bucket(
        ctx,
        s3_resource=fake_s3_resource,
        adj_opex_comp_gzip_path=gzip_path,
    )

    assert captured["s3_resource"] is fake_s3_resource
    assert captured["partition_def"] == "partdef"
    assert captured["path"] == gzip_path


def test_copy_adj_opex_comp_report_s3_bucket_raises_on_none_path(
    monkeypatch: pytest.MonkeyPatch,
):
    """copy_adj_opex_comp_report_s3_bucket should raise if upstream path is None."""
    fake_s3_resource = object()
    ctx = _ctx_with_resources()

    monkeypatch.setattr(
        asset_mod.partition_utils,
        "build_partition_def",
        lambda *_a, **_k: "partdef",
    )

    with pytest.raises(dagster.Failure):
        asset_mod.copy_opex_actual_s3_bucket(
            ctx,
            s3_resource=fake_s3_resource,
            adj_opex_comp_gzip_path=None,
        )


def test_load_adj_opex_comp_report_snowflake_table_calls_copy(
    monkeypatch: pytest.MonkeyPatch,
):
    """load_adj_opex_comp_report_snowflake_table should call COPY into Snowflake."""
    fake_s3_resource = object()

    class _Conn:
        """mock connection"""

        def __enter__(self):
            """mock return connection"""
            return "CONN"

        def __exit__(self, exc_type, exc, tb):
            """mock connection exit"""
            _ = (exc_type, exc, tb)
            return False

    class _Snowflake:
        """mock snowflake"""

        def get_connection(self):
            """mock snowflake connection"""
            return _Conn()

    fake_snowflake = _Snowflake()
    ctx = _ctx_with_resources()

    monkeypatch.setattr(
        asset_mod.partition_utils,
        "build_partition_def",
        lambda *_a, **_k: "partdef",
    )

    calls: dict[str, object] = {}

    class _Client:
        """mock snowflake client"""

        def __init__(self, *_args):
            """mock init snowflake client"""
            calls["conn"] = _args[-1]

        def copy_file_into_table(self, table, partition_def):
            """mock copy file into table"""
            calls["table"] = table
            calls["partition_def"] = partition_def

    monkeypatch.setattr(asset_mod.sn_snowflake, "Client", _Client)

    asset_mod.load_opex_actual_snowflake(
        ctx,
        s3_resource=fake_s3_resource,
        snowflake=fake_snowflake,
    )

    assert calls["partition_def"] == "partdef"
    assert (
        calls["table"]
        == adaptive_constants.ADJ_OPEX_COMPARE_REGION_MONTH_ACTUAL
    )
