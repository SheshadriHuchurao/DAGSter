"""Unit tests for the `_price_books` helpers."""

import datetime
import pathlib
import xml.etree.ElementTree as element_tree

import pandas as pd
import pytest

from sharkninja.dtc_pricing import _geography, _price_books

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_add_header() -> None:
    """Tests the helper `_add_header`."""
    pricebooks = element_tree.Element("pricebooks")
    pricebook = element_tree.SubElement(pricebooks, "pricebook")

    _price_books._add_header(_geography.UNITED_STATES, pricebook)

    header = pricebook.find("header")
    assert header is not None
    assert header.get("pricebook-id") == "US_USD_SharkNinja_Sale"
    assert header.findtext("currency") == "USD"
    assert header.findtext("display-name") == "US USD SharkNinja Sale"
    assert header.findtext("online-flag") == "true"
    assert header.findtext("parent") == "US_USD_SharkNinja_List"


def test_price_table_adder_filters_expired_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tests `_PriceTableAdder` filtering logic."""
    root = element_tree.Element("pricebooks")
    pricebook = element_tree.SubElement(root, "pricebook")
    adder = _price_books._PriceTableAdder(
        _geography.UNITED_STATES.time_zone, pricebook
    )

    fixed_now = datetime.datetime(2025, 2, 10, tzinfo=datetime.timezone.utc)
    monkeypatch.setattr(
        _price_books.timestamp_utils, "get_current_time_utc", lambda: fixed_now
    )

    active_row = {
        "SITE_SKU": "SKU1A",
        "ONLINE_FROM": "2025-02-11",
        "ONLINE_TO": "2025-02-12",
        "NEW_PRICE_USD": "12.00",
    }
    expired_row = {
        "SITE_SKU": "SKU1A",
        "ONLINE_FROM": "2025-02-01",
        "ONLINE_TO": "2025-02-02",
        "NEW_PRICE_USD": "10.00",
    }

    adder.conditionally_add_price_table(expired_row)
    adder.conditionally_add_price_table(active_row)

    price_tables = pricebook.find("price-tables")
    assert price_tables is not None
    entries = price_tables.findall("price-table")
    assert len(entries) == 1
    entry = entries[0]
    assert entry.get("product-id") == "SKU1A"
    assert entry.findtext("online-from") == "2025-02-11T08:00:00Z"
    assert entry.findtext("online-to") == "2025-02-13T07:59:59Z"
    amount = entry.find("amount")
    assert amount is not None
    assert amount.text == "12.00"


def test_price_table_adder_raises_for_reversed_dates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ensures `_PriceTableAdder` validates chronological order."""
    root = element_tree.Element("pricebooks")
    pricebook = element_tree.SubElement(root, "pricebook")
    adder = _price_books._PriceTableAdder(
        _geography.UNITED_STATES.time_zone, pricebook
    )

    fixed_now = datetime.datetime(2025, 2, 10, tzinfo=datetime.timezone.utc)
    monkeypatch.setattr(
        _price_books.timestamp_utils, "get_current_time_utc", lambda: fixed_now
    )

    row = {
        "SITE_SKU": "SKU1A",
        "ONLINE_FROM": "2025-02-12",
        "ONLINE_TO": "2025-02-11",
        "NEW_PRICE_USD": "12.00",
    }

    with pytest.raises(ValueError, match="end date 2025-02-11"):
        adder.conditionally_add_price_table(row)


def test_price_table_adder_raises_for_overlapping_spans(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ensures `_PriceTableAdder` catches overlaps for the same SKU."""
    root = element_tree.Element("pricebooks")
    pricebook = element_tree.SubElement(root, "pricebook")
    adder = _price_books._PriceTableAdder(
        _geography.UNITED_STATES.time_zone, pricebook
    )

    fixed_now = datetime.datetime(2025, 2, 10, tzinfo=datetime.timezone.utc)
    monkeypatch.setattr(
        _price_books.timestamp_utils, "get_current_time_utc", lambda: fixed_now
    )

    first_row = {
        "SITE_SKU": "SKU1A",
        "ONLINE_FROM": "2025-02-12",
        "ONLINE_TO": "2025-02-14",
        "NEW_PRICE_USD": "12.00",
    }
    overlapping_row = {
        "SITE_SKU": "SKU1A",
        "ONLINE_FROM": "2025-02-14",
        "ONLINE_TO": "2025-02-15",
        "NEW_PRICE_USD": "15.00",
    }

    adder.conditionally_add_price_table(first_row)
    with pytest.raises(ValueError, match="Overlapping price spans"):
        adder.conditionally_add_price_table(overlapping_row)


def test_build_creates_pricebook(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests the public `build` function."""
    fixed_now = datetime.datetime(2025, 2, 10, tzinfo=datetime.timezone.utc)
    monkeypatch.setattr(
        _price_books.timestamp_utils, "get_current_time_utc", lambda: fixed_now
    )

    csv_path = tmp_path / "shark.csv"
    pd.DataFrame(
        [
            {
                "SKU": "SKU1",
                "SITE_SKU": "SKU1A",
                "NEW_PRICE_USD": "10.00",
                "ONLINE_FROM": "2025-02-09",
                "ONLINE_TO": "2025-02-10",
            },
            {
                "SKU": "SKU1",
                "SITE_SKU": "SKU1A",
                "NEW_PRICE_USD": "12.00",
                "ONLINE_FROM": "2025-02-11",
                "ONLINE_TO": "2025-02-12",
            },
            {
                "SKU": "SKU2",
                "SITE_SKU": "SKU2B",
                "NEW_PRICE_USD": "20.00",
                "ONLINE_FROM": "2025-02-11",
                "ONLINE_TO": "2025-02-11",
            },
            {
                "SKU": "SKU3",
                "SITE_SKU": "SKU3C",
                "NEW_PRICE_USD": "30.00",
                "ONLINE_FROM": "2024-12-01",
                "ONLINE_TO": "2024-12-15",
            },
        ]
    ).to_csv(csv_path, index=False)

    country = _geography.UNITED_STATES
    file_mapping = {country: [csv_path]}

    output_path = _price_books.build(tmp_path, file_mapping)

    assert output_path.exists()
    tree = element_tree.parse(output_path)
    ns = {"pb": _price_books._NAME_SPACE}
    price_tables = tree.getroot().find("pb:pricebook/pb:price-tables", ns)
    assert price_tables is not None
    entries = price_tables.findall("pb:price-table", ns)
    # The expired SKU3 row should be ignored.
    assert len(entries) == 3

    def text_with_ns(element: element_tree.Element, local_name: str) -> str:
        return element.findtext(f"pb:{local_name}", default="", namespaces=ns)

    assert {
        (
            entry.get("product-id"),
            text_with_ns(entry, "online-from"),
            text_with_ns(entry, "online-to"),
        )
        for entry in entries
    } == {
        ("SKU1A", "2025-02-09T08:00:00Z", "2025-02-11T07:59:59Z"),
        ("SKU1A", "2025-02-11T08:00:00Z", "2025-02-13T07:59:59Z"),
        ("SKU2B", "2025-02-11T08:00:00Z", "2025-02-12T07:59:59Z"),
    }


def test_helpers_for_dates() -> None:
    """Tests `_to_date` and `_append_time`."""
    assert _price_books._to_date("2025-03-01") == datetime.date(2025, 3, 1)
    independence_day = datetime.datetime(
        2025, 7, 4, 7, 45, tzinfo=_geography.UNITED_STATES.time_zone
    )
    assert (
        _price_books._to_zulu_format(independence_day)
        == "2025-07-04T14:45:00Z"
    )
    christmas = datetime.datetime(
        2025, 12, 25, 9, 0, tzinfo=_geography.UNITED_STATES.time_zone
    )
    assert _price_books._to_zulu_format(christmas) == "2025-12-25T17:00:00Z"
