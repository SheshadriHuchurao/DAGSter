"""In this module are tests for the module `_transform`."""

import datetime
import decimal
from typing import Any

import pytest

from sharkninja.meli_vendor_performance import _constants, _transform
from tests.unit.meli_vendor_performance import _report

_WEEK_START = datetime.date(2026, 11, 23)
_REQUEST_DATE = datetime.date(2026, 11, 30)


@pytest.mark.parametrize(
    "value,expected",
    [
        ("3750.0", decimal.Decimal("3750.0")),
        ("12.5%", decimal.Decimal("12.5")),
        ("-13.0%", decimal.Decimal("-13.0")),
        (" 7 ", decimal.Decimal("7")),
        (None, None),
        ("-", None),
        ("", None),
        ("n/a", None),
        ("NaN", None),
        ("Infinity", None),
    ],
)
def test_parse_number(value: Any, expected: decimal.Decimal | None) -> None:
    """Tests that a value becomes a decimal, or None if it is missing."""
    assert _transform.parse_number(value) == expected


def test_normalize_report_makes_three_data_sets() -> None:
    """Tests that every data set has rows with the declared fields."""
    report = _report.make_report(_WEEK_START)
    rows = _transform.normalize_report(report, _REQUEST_DATE)
    assert set(rows) == {
        _constants.PERIODS,
        _constants.SUMMARY_METRICS,
        _constants.PRODUCTS,
    }
    for name, data_set_rows in rows.items():
        expected = set(_transform.FIELD_NAMES_BY_DATA_SET[name])
        for row in data_set_rows:
            assert set(row) == expected


def test_normalize_report_common_columns() -> None:
    """Tests the columns which every row carries."""
    rows = _transform.normalize_report(
        _report.make_report(_WEEK_START), _REQUEST_DATE
    )
    for data_set_rows in rows.values():
        for row in data_set_rows:
            assert row["site_id"] == "MLM"
            assert row["vendor_id"] == 1234
            assert row["week_start"] == "2026-11-23"
            assert row["week_end"] == "2026-11-29"
            assert row["report_date"] == "2026-11-30"


def test_normalize_report_periods() -> None:
    """Tests that there is one row for each period."""
    rows = _transform.normalize_report(
        _report.make_report(_WEEK_START), _REQUEST_DATE
    )
    periods = rows[_constants.PERIODS]
    assert [row["period_id"] for row in periods] == [
        "T4W",
        "WK-1",
        "WK",
        "MTD",
        "YTD",
    ]


def test_normalize_report_summary_values() -> None:
    """Tests the raw value, the number and the percent flag."""
    rows = _transform.normalize_report(
        _report.make_report(_WEEK_START), _REQUEST_DATE
    )
    summary = rows[_constants.SUMMARY_METRICS]
    assert len(summary) == 4 * 5
    by_key = {(r["metric_name"], r["period_id"]): r for r in summary}
    cvr_week = by_key[("CVR", "WK")]
    assert cvr_week["raw_value"] == "1.5%"
    assert cvr_week["numeric_value"] == decimal.Decimal("1.5")
    assert cvr_week["is_percent"] is True
    gmv_week = by_key[("GMV", "WK")]
    assert gmv_week["is_percent"] is False
    assert by_key[("GMV", "WK-1")]["numeric_value"] is None
    assert by_key[("GMV", "WK-1")]["raw_value"] == "-"
    assert by_key[("GMV", "MTD")]["raw_value"] is None


def test_normalize_report_products() -> None:
    """Tests that missing text and numbers become None."""
    rows = _transform.normalize_report(
        _report.make_report(_WEEK_START), _REQUEST_DATE
    )
    products = rows[_constants.PRODUCTS]
    assert [row["sku"] for row in products] == ["SKU-0", "SKU-1"]
    first = products[0]
    assert first["gtin"] == "00123"
    assert first["brand"] is None
    assert first["stock_transfer_units"] is None
    assert first["stock_available_units"] == decimal.Decimal("10")
    assert first["stock_aging_over_60_percent"] == decimal.Decimal("0.25")
    assert first["sales_wk"] == decimal.Decimal("3")


def test_normalize_report_without_products_or_summary() -> None:
    """Tests that a report with only periods still normalizes."""
    report = _report.make_report(_WEEK_START)
    report["products"] = []
    report["data"]["summary"] = None
    rows = _transform.normalize_report(report, _REQUEST_DATE)
    assert not rows[_constants.PRODUCTS]
    assert not rows[_constants.SUMMARY_METRICS]
    assert len(rows[_constants.PERIODS]) == 5


def test_normalize_report_rejects_a_product_without_sku() -> None:
    """Tests that a product with no SKU is an error."""
    report = _report.make_report(_WEEK_START)
    report["products"][0]["sku"] = "-"
    with pytest.raises(ValueError, match="no SKU"):
        _transform.normalize_report(report, _REQUEST_DATE)
