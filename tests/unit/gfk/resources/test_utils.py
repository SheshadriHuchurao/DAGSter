"""Unit tests for sharkninja.gfk.resources._utils (mypy-friendly)."""

from __future__ import annotations

import gzip
import io
import types
from typing import Any, Callable, cast

import pandas as pd
import pytest

from dagster import InitResourceContext
from sharkninja.gfk import _constants as _gfk_constant
from sharkninja.gfk.resources._utils import (
    compress_dataframe,
    get_table_name_by_report_id,
    gfk_report_resource,
)


def _fake_init_context(resource_config: dict) -> InitResourceContext:
    """Return a minimal InitResourceContext-typed stub for resource function calls."""
    stub = types.SimpleNamespace(resource_config=resource_config)
    return cast(InitResourceContext, stub)


def test_gfk_report_resource_returns_expected_dict() -> None:
    """Ensure gfk_report_resource returns correct metadata dictionary."""
    init_context = _fake_init_context(
        {
            "monthly_report_id": "5590700",
            "monthly_report_name": "GB Mth SKU SKA +FC",
            "data_key": "ITEM",
        }
    )

    resource_fn = cast(
        Callable[[InitResourceContext], dict[str, Any]],
        gfk_report_resource.resource_fn,
    )
    result = resource_fn(init_context)

    assert result["report_id"] == "5590700"
    assert result["report_name"] == "GB Mth SKU SKA +FC"
    assert result["data_key"] == "ITEM"


def test_compress_dataframe_creates_valid_gzip() -> None:
    """Ensure returned BytesIO contains valid gzipped CSV."""
    df = pd.DataFrame({"col1": [1, 2], "col2": ["A", "B"]})

    gz_buffer = compress_dataframe(df)
    assert isinstance(gz_buffer, io.BytesIO)

    gz_buffer.seek(0)
    with gzip.GzipFile(fileobj=gz_buffer, mode="rb") as gz:
        decompressed = gz.read().decode("utf-8")

    assert "col1,col2" in decompressed
    assert "1,A" in decompressed
    assert "2,B" in decompressed


@pytest.mark.parametrize(
    "report_id,expected_table",
    [
        (
            cast(int, _gfk_constant.MONTHLY_REPORT_LIST[0]["report_id"]),
            "brands_monthly_revised",
        ),
        (
            cast(int, _gfk_constant.MONTHLY_REPORT_LIST[2]["report_id"]),
            "items_monthly_revised",
        ),
        (5599450, "brands_monthly_revised"),  # Scandinavia Brand
        (5599440, "items_monthly_revised"),  # Scandinavia Item
    ],
)
def test_get_table_name_by_report_id_valid(
    report_id: int, expected_table: str
) -> None:
    """Ensure correct table name is returned for known report IDs."""
    assert get_table_name_by_report_id(report_id) == expected_table


def test_get_table_name_by_report_id_not_found() -> None:
    """Should return None for unknown report ID."""
    assert get_table_name_by_report_id(9999999) is None
