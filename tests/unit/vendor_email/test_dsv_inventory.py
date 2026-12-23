"""Tests DSV Ontario's inventory feeds against live headers of
2026-09-02 to 2026-10-08."""

import pathlib
from typing import Final
from unittest import mock

from sharkninja.vendor_email import _parsing
from sharkninja.vendor_email.records import dsv_inventory

_BANNER: Final = (
    "RPWMS|SENDMAILBOX|DSV_WMS_RP02|CASHRKON|20261008000547|"
    "SHARKNINJA-REPORT-|.CSV|"
)
_LIVE_HEADERS: Final = {
    "dsv_inventory_activity": (
        "Facility,Activity Date,Item,QTY,Transaction Type,Order_ID,"
        "Shipment_ID,PO,Receipt Status,Reference,RMA,Shipper,INV Status"
    ),
    "dsv_ic_adjustment": (
        "Adjustment Date,SKU,Reason Code,Reason Code Description,"
        "Bin Location,Adjustment Note,Comments/Remarks,Comments/Remarks 2,"
        "Net Change Qty"
    ),
    "dsv_inventory_detail": (
        "DATE,ITEM_CATEGORY,ITEM_SUBCATEGORY,ITEM,BRAND,|ITEM_TYPE,"
        "ITEM_DESCRIPTION,INV_ORGANIZATION,INV_STATUS,INV_ DESCRIPTION,"
        "CUSTOMER_NAME,UPC,LPN_NUMBER,INBOUND_PO,LOCATION_CODE,MAX_VOLUME,"
        "LOT_CODE,VELOCITY,RECEIPT_DATE,EXPIRY_DATE,DATE_CODE,AGING,GTIN#,"
        "QTY_ON_HAND,CARTONS_ON_HAND,PALLETS_ON_HAND"
    ),
    "dsv_cycle_count": (
        "Counted Date,WMS Item,Oracle Item,Item Long Description,Velocity,"
        "Location,Inv Org,Quantity System,Quantity Counted,"
        "Quantity Variance,Accuracy,Last Counted Date"
    ),
}
LIVE_HEADERS: Final = tuple(
    (feed, tuple(_LIVE_HEADERS[feed.feed_id].split(",")))
    for feed in dsv_inventory.FEEDS
)


def test_the_banner_line_above_the_headers_is_skipped(
    tmp_path: pathlib.Path,
) -> None:
    """The WMS mailer writes a banner line first. The header is the second
    line. The first data row is row 1."""
    path = tmp_path / "activity.csv"
    path.write_text(
        f"{_BANNER}\n{_LIVE_HEADERS['dsv_inventory_activity']}\n"
        "DSVONT,07102026,BU3621C,-11,Adjustment,,,,,,,,AV\n",
        encoding="utf-8",
    )
    feed = dsv_inventory.INVENTORY_ACTIVITY
    parsed = _parsing.parse_file(path, path.name, feed, mock.MagicMock())
    row = parsed.frame.iloc[0]
    assert (row["facility"], row["qty"], row["_row_number"]) == (
        "DSVONT",
        "-11",
        1,
    )
    assert parsed.unreadable == {}
    assert set(parsed.absent) == {c.header for c in feed.columns if c.optional}


def test_the_junk_columns_are_marked_in_the_table() -> None:
    """A comment labels each column that Fivetran made from data."""
    for feed in (
        dsv_inventory.INVENTORY_ACTIVITY,
        dsv_inventory.IC_ADJUSTMENT,
    ):
        for column in feed.columns:
            if column.optional:
                assert column.comment.startswith("JUNK: ")
