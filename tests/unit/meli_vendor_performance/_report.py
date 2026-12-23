"""A synthetic report for the tests. It holds no real data."""

import datetime
from typing import Any

_METRIC_NAMES = ("GMV", "SI", "STOCK_UNITS", "CVR")


def make_report(
    week_start: datetime.date, product_count: int = 2
) -> dict[str, Any]:
    """Returns a report in the shape which `_api.fetch_weekly_report` returns."""
    week_end = week_start + datetime.timedelta(days=6)
    first = week_start.isoformat()
    last = week_end.isoformat()
    periods = [
        {"id": "T4W", "name": "T4w", "startDate": first, "endDate": last},
        {"id": "WK-1", "name": "Wk-1", "startDate": first, "endDate": last},
        {"id": "WK", "name": "Wk", "startDate": first, "endDate": last},
        {"id": "MTD", "name": "MTD", "startDate": first, "endDate": last},
        {"id": "YTD", "name": "YTD", "startDate": first, "endDate": last},
    ]
    rows = [
        {
            "metricName": name,
            "values": {
                "t4w": "4.0",
                "wk1": "-",
                "wk": "1.5%" if name == "CVR" else "1.5",
                "mtd": None,
                "ytd": "9",
            },
        }
        for name in _METRIC_NAMES
    ]
    products = [
        {
            "sku": f"SKU-{index}",
            "title": f"Product {index}",
            "gtin": "00123",
            "category": "Category",
            "brand": "-",
            "stock": {
                "availableUnits": "10",
                "transferUnits": "-",
                "doh": "7",
                "valueLC": "100.5",
                "agingOver60Percent": "0.25",
            },
            "sales": {"t4w": "8", "wk1": "2", "wk": "3", "mtd": "5"},
        }
        for index in range(product_count)
    ]
    return {
        "status": "GENERATED",
        "data": {
            "siteId": "MLM",
            "vendorId": 1234,
            "generatedAt": "2026-12-04T21:57:14.920117129Z",
            "periods": periods,
            "summary": {"rows": rows},
        },
        "products": products,
        "total": product_count,
    }
