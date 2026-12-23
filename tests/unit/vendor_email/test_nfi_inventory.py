"""Tests NFI's inventory and cycle count feeds against live headers of
2026-09-02 and 2026-10-08."""

import datetime
import pathlib
from typing import Final
from unittest import mock

import openpyxl

from sharkninja.vendor_email import (
    _graph,
    _matching,
    _parsing,
    catalog,
)
from sharkninja.vendor_email.records import nfi_inventory
from tests.unit.vendor_email import _helpers, _parsing_helpers

_INVENTORY_HEADERS: Final = (
    "SKU",
    "Ptwy Type",
    "Sku Barcode",
    "Sku Description",
    "Product Type",
    "LPN",
    "Purchase Order #",
    "Partial Pallet (Y/N)",
    "ASN",
    "ASN Ship From",
    "ASN Ship Date",
    "Receipt Date",
    "Consume Priority Date (CPD)",
    "Date Code",
    "Manufacturing Date",
    "Expiration Date",
    "Aging",
    "Country of Origin",
    "Display Location",
    "Barcode Location",
    "Loc Class",
    "Putaway Zone",
    "Location Size Type",
    "OnHand Qty Unit",
    "On Hand Qty CS",
    "Allocated Qty Unit",
    "Allocated Qty CS",
    "Item Standard PLT Qty",
    "Weight",
    "Volume",
    "Allocatable",
    "Locked",
    "Lock Code",
    "Customer Inventory Status",
    "iLPN Status",
    "iLPN Status Description",
    "oLPN Status",
    "oLPN Status Description",
    "LPN Rcvd Date",
    "Summary(ON_HAND_QTY)",
    "Summary(ALLOCATED_QTY)",
    "Summary(LPN_WEIGHT)",
    "Summary(LPN_VOLUME)",
)
_CYCLE_COUNT_HEADERS: Final = (
    None,
    "Count ID",
    "Count Date",
    "User",
    "Locn Brcd",
    "Item",
    "LPNs",
    "Expected Cases",
    "Expected Ea",
    "Actual Ea",
    "Case Variance",
    "Ea Variance",
    "Total(EXPECTED_CASE_NBR)",
    "Total(EXPECTED_INVN_QTY)",
    "Total(ACTUAL_CASE_NBR)",
    "Total(ACTUAL_INVN_QTY)",
    "Total(Case Variance)",
    "Total(Ea Variance)",
    "Total_ABS_Case_Variance",
    "Total_ABS_Ea_Variance",
)
# The 607 pick slip report's header row as delivered on 2026-10-21, in
# order, independent of the record.
PICKSLIP_607_HEADERS: Final = tuple(
    (
        "pickslip carrier description bol pro customer customer_code item "
        "customer_po original_total_units original_total_cartons "
        "original_total_value total_units total_cartons total_pallets "
        "total_value load_id trailer_id shipment_create_date "
        "customer_scheduled_ship_date order_end_date routing_received_date "
        "current_appt original_appt Appointment_Note departure_time "
        "routing_status status reason_code ship_to_address1 ship_to_city "
        "ship_to_state event_id"
    ).split()
)
# The cycle count's first column has no header.
LIVE_HEADERS: Final = (
    *(
        (
            feed,
            (
                _CYCLE_COUNT_HEADERS[1:]
                if "cycle_count" in feed.feed_id
                else _INVENTORY_HEADERS
            ),
        )
        for feed in nfi_inventory.FEEDS
        if feed is not nfi_inventory.PICKSLIP_607
    ),
    (nfi_inventory.PICKSLIP_607, PICKSLIP_607_HEADERS),
)
_CYCLE_COUNT_607: Final = (
    "Report view of WM-SHK-INV116 Cycle Count Detail Report(607- 1AMEST).xlsx"
)
_CYCLE_COUNT_220: Final = (
    "Report view of WM-SHK-INV116 Cycle Count Detail Report "
    "(SHRK220 - 1AM EST).xlsx"
)
_SENDER: Final = "sci2022@nfiindustries.com"


def test_camel_case_headers_keep_the_fivetran_names() -> None:
    """Fivetran split `OnHand` and `iLPN`. dbt reads those names."""
    for feed in (nfi_inventory.INVENTORY_607, nfi_inventory.INVENTORY_220):
        renamed = {
            c.header: c.name for c in feed.columns if c.header != c.name
        }
        assert renamed == {
            "onhand_qty_unit": "on_hand_qty_unit",
            "ilpn_status": "i_lpn_status",
            "ilpn_status_description": "i_lpn_status_description",
            "olpn_status": "o_lpn_status",
            "olpn_status_description": "o_lpn_status_description",
        }


def test_the_220_cycle_count_beside_607_is_ignored() -> None:
    """Both reports come on one message. 607 loads. Site 220 has closed and
    its report holds only a header, so it is ignored, never quarantined."""
    message = _helpers.message(
        _helpers.attachment(_CYCLE_COUNT_607, identifier="a-607"),
        _helpers.attachment(_CYCLE_COUNT_220, identifier="a-220"),
        sender=_SENDER,
        recipients=nfi_inventory.CYCLE_COUNT_607.aliases,
    )
    loaded, beside = (_decide(message, index) for index in (0, 1))
    assert (loaded.action, loaded.feed) == (
        "load",
        nfi_inventory.CYCLE_COUNT_607,
    )
    assert (beside.action, beside.feed) == ("ignore", None)


def test_count_dates_load_as_utc_instants(tmp_path: pathlib.Path) -> None:
    """The workbook's naive times are UTC, as Fivetran stored them."""
    row: list[object] = [
        None,
        207403,
        datetime.datetime(2026, 10, 7, 7, 17, 22),
    ]
    row += ["9446013", "1B19016110", None, *[0] * 6, *[None] * 8]
    path = _workbook(tmp_path, [list(_CYCLE_COUNT_HEADERS), row])
    parsed = _parsing.parse_file(
        path, path.name, nfi_inventory.CYCLE_COUNT_607, mock.MagicMock()
    )
    assert parsed.frame.loc[0, "count_date"] == (
        "2026-10-07T07:17:22.000000+00:00"
    )
    assert (parsed.undeclared, parsed.unreadable) == ((), {})


def test_an_empty_report_loads_no_rows(tmp_path: pathlib.Path) -> None:
    """Ontario's reports carry only the header since 2026-07-21."""
    path = _workbook(tmp_path, [list(_INVENTORY_HEADERS)])
    parsed = _parsing.parse_file(
        path, path.name, nfi_inventory.INVENTORY_220, mock.MagicMock()
    )
    assert len(parsed.frame) == 0
    assert parsed.absent == ()


def test_a_607_pick_slip_row_reads_from_tab_separated_utf_16(
    tmp_path: pathlib.Path,
) -> None:
    """The report as NFI sends it: UTF-16, tabs, a `.csv` name."""
    row = dict.fromkeys(PICKSLIP_607_HEADERS, "")
    row |= {
        "pickslip": "80797332",
        "item": "DZ550",
        "total_units": "28",
        "total_value": "1234.5",
        "shipment_create_date": "2026-08-25 06:08:33.000",
        "Appointment_Note": "dock 4",
    }
    text = "\t".join(row) + "\r\n" + "\t".join(row.values()) + "\r\n"
    name = "Report view of WM-SHK-OUT110 Pickslip Report(607-2 hour).csv"
    path = _parsing_helpers.write(tmp_path, "a", text.encode("utf-16"))
    parsed = _parsing.parse_file(
        path, name, nfi_inventory.PICKSLIP_607, _parsing_helpers.LOGGER
    )
    (record,) = parsed.frame.to_dict("records")
    assert record["pickslip"] == "80797332"
    assert record["total_units"] == "28"
    assert record["shipment_create_date"] == "2026-08-25 06:08:33.000000"
    assert record["appointment_note"] == "dock 4"
    assert not any(parsed.unreadable.values())


def _decide(message: _graph.Message, index: int = 0) -> _matching.Decision:
    """The decision for one attachment of a message."""
    return _matching.decide(message, message.attachments[index], catalog.FEEDS)


def _workbook(
    tmp_path: pathlib.Path, rows: list[list[object]]
) -> pathlib.Path:
    """A report workbook: one sheet named `page`, as NFI sends it."""
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    assert sheet is not None
    sheet.title = "page"
    for row in rows:
        sheet.append(row)
    path = tmp_path / "report.xlsx"
    workbook.save(path)
    return path
