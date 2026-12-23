"""Transforms a report into the rows of three tables.

The API sends numbers as strings. A "-" or a null means that the value is missing.
"""

import datetime
import decimal
from typing import Any, Final

from sharkninja.meli_vendor_performance import _constants

PERIODS_FIELD_NAMES: Final = (
    "site_id",
    "vendor_id",
    "week_start",
    "week_end",
    "report_date",
    "generated_at",
    "period_id",
    "period_name",
    "start_date",
    "end_date",
)
SUMMARY_METRICS_FIELD_NAMES: Final = (
    "site_id",
    "vendor_id",
    "week_start",
    "week_end",
    "report_date",
    "generated_at",
    "metric_name",
    "period_id",
    "raw_value",
    "numeric_value",
    "is_percent",
)
PRODUCTS_FIELD_NAMES: Final = (
    "site_id",
    "vendor_id",
    "week_start",
    "week_end",
    "report_date",
    "generated_at",
    "sku",
    "title",
    "gtin",
    "category",
    "brand",
    "stock_available_units",
    "stock_transfer_units",
    "stock_doh",
    "stock_value_lc",
    "stock_aging_over_60_percent",
    "sales_t4w",
    "sales_wk1",
    "sales_wk",
    "sales_mtd",
)
FIELD_NAMES_BY_DATA_SET: Final = {
    _constants.PERIODS: PERIODS_FIELD_NAMES,
    _constants.SUMMARY_METRICS: SUMMARY_METRICS_FIELD_NAMES,
    _constants.PRODUCTS: PRODUCTS_FIELD_NAMES,
}

_PERIOD_IDS_BY_VALUE_KEY: Final = {
    "t4w": "T4W",
    "wk1": "WK-1",
    "wk": "WK",
    "mtd": "MTD",
    "ytd": "YTD",
}


def normalize_report(
    report: dict[str, Any], report_date: datetime.date
) -> dict[str, list[dict[str, Any]]]:
    """Turns a report into rows, grouped by data set.

    Args:
        report: The report, as `_api.fetch_weekly_report` returns it.
        report_date: The date which the request carried.

    Returns:
        The rows of each data set, keyed by the name of the data set.

    Raises:
        ValueError: A product has no SKU, which its key requires.
    """
    data = report["data"]
    periods = data.get("periods", [])
    week: dict[str, Any] = next(
        (p for p in periods if p.get("id") == "WK"), {}
    )
    common = {
        "site_id": data.get("siteId"),
        "vendor_id": data.get("vendorId"),
        "week_start": week.get("startDate"),
        "week_end": week.get("endDate"),
        "report_date": report_date.isoformat(),
        "generated_at": data.get("generatedAt"),
    }
    return {
        _constants.PERIODS: _period_rows(common, periods),
        _constants.SUMMARY_METRICS: _summary_rows(common, data),
        _constants.PRODUCTS: _product_rows(common, report),
    }


def parse_number(value: Any) -> decimal.Decimal | None:
    """Returns a decimal from "3750.0" or "12.5%".

    Returns None for a null, for "-" and for text which is not a number.
    """
    if value is None:
        return None
    text = str(value).strip().rstrip("%").strip()
    if text in ("", "-"):
        return None
    try:
        parsed = decimal.Decimal(text)
    except decimal.InvalidOperation:
        return None
    return parsed if parsed.is_finite() else None


def _period_rows(
    common: dict[str, Any], periods: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Returns one row for each period."""
    return [
        {
            **common,
            "period_id": period.get("id"),
            "period_name": period.get("name"),
            "start_date": period.get("startDate"),
            "end_date": period.get("endDate"),
        }
        for period in periods
    ]


def _summary_rows(
    common: dict[str, Any], data: dict[str, Any]
) -> list[dict[str, Any]]:
    """Returns one row for each metric and period. A trailing "%" sets `is_percent`."""
    rows = []
    for metric in (data.get("summary") or {}).get("rows", []):
        values = metric.get("values") or {}
        for key, period_id in _PERIOD_IDS_BY_VALUE_KEY.items():
            raw = values.get(key)
            rows.append(
                {
                    **common,
                    "metric_name": metric.get("metricName"),
                    "period_id": period_id,
                    "raw_value": raw,
                    "numeric_value": parse_number(raw),
                    "is_percent": isinstance(raw, str)
                    and raw.strip().endswith("%"),
                }
            )
    return rows


def _product_rows(
    common: dict[str, Any], report: dict[str, Any]
) -> list[dict[str, Any]]:
    """Returns one row for each product."""
    rows = []
    for item in report.get("products", []):
        sku = _text_or_none(item.get("sku"))
        if sku is None:
            raise ValueError("A product has no SKU")
        stock = item.get("stock") or {}
        sales = item.get("sales") or {}
        rows.append(
            {
                **common,
                "sku": sku,
                "title": item.get("title"),
                "gtin": _text_or_none(item.get("gtin")),
                "category": _text_or_none(item.get("category")),
                "brand": _text_or_none(item.get("brand")),
                "stock_available_units": parse_number(
                    stock.get("availableUnits")
                ),
                "stock_transfer_units": parse_number(
                    stock.get("transferUnits")
                ),
                "stock_doh": parse_number(stock.get("doh")),
                "stock_value_lc": parse_number(stock.get("valueLC")),
                "stock_aging_over_60_percent": parse_number(
                    stock.get("agingOver60Percent")
                ),
                "sales_t4w": parse_number(sales.get("t4w")),
                "sales_wk1": parse_number(sales.get("wk1")),
                "sales_wk": parse_number(sales.get("wk")),
                "sales_mtd": parse_number(sales.get("mtd")),
            }
        )
    return rows


def _text_or_none(value: Any) -> str | None:
    """Returns text. A null, an empty text and "-" become None."""
    if value is None:
        return None
    text = str(value)
    return None if text.strip() in ("", "-") else text
