"""Tests the DSV feeds' newer senders and file layouts."""

import logging
import pathlib
import shutil
from typing import Final

import pytest

from sharkninja.vendor_email import _feeds, _parsing, catalog
from sharkninja.vendor_email.records import dsv_europe
from tests.unit.vendor_email import _helpers

# The header row of the live `.xlsx` list from anuj.shah@dsv.com: headers only.
_DSV_PICKSLIP_D2C_XLSX_HEADERS: Final = (
    "pickslip carrier description bol customer customer_code item customer_po "
    "original_total_unit original_total_cartons original_total_value "
    "total_units total_cartons total_pallets total_value load_id trailer_id "
    "shipment_create_date customer_scheduled_ship_date order_end_date "
    "departure_time status ship_to_address1 ship_to_city ship_to_state "
    "tracking_numbers"
).split()
# The live Tholen CSV header row, from both senders.
_THOLEN_CSV_HEADERS: Final = (
    "SHIPMENT NUMBER|CARRIER|DELIVERY NOTE NUMBER|CARRIER REFERENCE NUMBER|"
    "CUSTOMER NAME|ITEM|ITEM DESC|CUSTOMER PO|ORIGINAL TOTAL UNITS|"
    "ORIGINAL TOTAL VALUE|ORIGINAL TOTAL CARTONS|ORIGINAL TOTAL PALLETS|"
    "TOTAL UNITS|TOTAL CARTONS|TOTAL PALLETS|QTY SHORT|TOTAL VALUE|"
    "BOOKING REFERENCE|TRAILER ID|SMALL PARCEL TRACKING|SHIPMENT CREATION DATE|"
    "BOOKING WINDOW START DATE|BOOKING WINDOW END DATE|"
    "CURRENT BOOKING / COLLECTION DATE|ORIGINAL BOOKING / COLLECTION DATE|"
    "APPOINTMENT REQUEST DATE|DRIVER ARRIVAL|DEPARTURE DATE|ROUTING STATUS|"
    "STATUS|REASON CODE|SHIP TO ADDRESS|SHIP TO CITY|SHIP TO COUNTRY"
).split("|")
_FIXTURES: Final = pathlib.Path(__file__).parent / "fixtures"
_OUTPUT_ALIAS: Final = ("smarketing+nuevillepick@sharkninja.com",)
_THOLEN_ALIAS: Final = ("smarketing+tholenpick@sharkninja.com",)


def _tholen_row(**cells: str) -> str:
    """One CSV row with live-shaped, synthetic values: a dot decimal, and
    day-first dates as text. `cells` replace values by header."""
    row = dict.fromkeys(_THOLEN_CSV_HEADERS, "")
    row.update(
        {
            "SHIPMENT NUMBER": "10000001",
            "ITEM DESC": "Example item",
            "ORIGINAL TOTAL UNITS": "12",
            "ORIGINAL TOTAL VALUE": "1234.50",
            "ORIGINAL TOTAL CARTONS": "2.25",
            "TOTAL UNITS": "12",
            "TOTAL CARTONS": "2",
            "TOTAL PALLETS": "1",
            "TOTAL VALUE": "1234.5",
            "SHIPMENT CREATION DATE": "31/12/2026 09:30",
            "DRIVER ARRIVAL": "13/12/2026 08:15",
            **cells,
        }
    )
    return "|".join(row.values())


def _tholen_file(tmp_path: pathlib.Path, *rows: str) -> pathlib.Path:
    """A Tholen CSV of the live header row and these rows."""
    path = tmp_path / "Pick Slip Report 0112-1112 1055.csv"
    path.write_text(
        "\n".join(["|".join(_THOLEN_CSV_HEADERS), *rows]) + "\n",
        encoding="utf-8",
    )
    return path


def test_dsvs_d2c_workbook_headers_map_onto_the_declared_columns() -> None:
    """The `.xlsx` list sends the four date headers without the trailing
    space of the `.xls` list. The header map reads both."""
    feed = next(f for f in catalog.FEEDS if f.feed_id == "dsv_pickslip_d2c")
    header_map = dict(feed.header_map)
    live = {
        header_map.get(key, key)
        for key in map(_feeds.header_key, _DSV_PICKSLIP_D2C_XLSX_HEADERS)
    }
    required = {c.header for c in feed.columns if not c.optional}
    assert required <= live <= {c.header for c in feed.columns}


def test_dsvs_dropship_orders_never_load_as_d2c_pick_slips() -> None:
    """The DS workbook has the D2C columns.
    Its file name stops it from loading into D2C."""
    decision = _helpers.decide(
        "anuj.shah@dsv.com",
        ("smarketing+dsvd2cpickslip@sharkninja.com",),
        "CASHRKON_DS_DROPSHIP_PICK_LIST_08122026_1600.xlsx",
    )
    assert (decision.action, decision.resolvable) == ("quarantine", False)


def test_tholens_pipe_separated_csv_parses(tmp_path: pathlib.Path) -> None:
    """The CSV reads with the pipe delimiter. Headers map and numbers
    type. Day-first dates stay text."""
    feed = dsv_europe.THOLEN
    path = _tholen_file(tmp_path, _tholen_row())
    parsed = _parsing.parse_file(
        path, path.name, feed, logging.getLogger(__name__)
    )
    assert parsed.undeclared == ()
    assert parsed.unreadable == {}
    first = parsed.frame.iloc[0]
    assert (first["original_total_units"], first["total_value"]) == (
        "12",
        "1234.5",
    )
    assert first["shipment_creation_date"] == "31/12/2026 09:30"


def test_a_stray_quote_in_a_tholen_field_never_merges_rows(
    tmp_path: pathlib.Path,
) -> None:
    """The pipe feed has no quote rule. A field that opens with `"` once
    joined the rows after it into one cell and lost them silently."""
    rows = [
        _tholen_row(**{"ITEM DESC": '"Shark vacuum 12 inch'}),
        _tholen_row(**{"ITEM DESC": '"Shark" Vacuum'}),
        _tholen_row(),
        _tholen_row(),
    ]
    path = _tholen_file(tmp_path, *rows)
    parsed = _parsing.parse_file(
        path, path.name, dsv_europe.THOLEN, logging.getLogger(__name__)
    )
    assert parsed.frame["item_desc"].tolist()[:2] == [
        '"Shark vacuum 12 inch',
        '"Shark" Vacuum',
    ]
    assert len(parsed.frame) == 4
    assert parsed.skipped_rows == ()


def test_an_xls_sheet_at_the_row_limit_is_flagged_but_loads(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A full BIFF sheet may be cut. It loads, flagged and logged. The
    fixture is a valid single-sheet `Output.xls`."""
    monkeypatch.setattr(_parsing, "_XLS_ROWS", 2)
    path = tmp_path / "Output.xls"
    shutil.copy(_FIXTURES / "nueville_output.xls", path)
    with caplog.at_level(logging.WARNING):
        parsed = _parsing.parse_file(
            path, path.name, dsv_europe.NUEVILLE, logging.getLogger("xls")
        )
    assert (len(parsed.frame), parsed.truncated) == (1, True)
    assert "fills the .xls row limit" in caplog.text


def test_nuevilles_pipe_csv_parses(tmp_path: pathlib.Path) -> None:
    """David's CSV has Tholen's pipe-separated layout. A comma or `;;` in
    a field stays in that field. Headers map and numbers type."""
    path = tmp_path / "Output.csv"
    shutil.copy(
        _tholen_file(
            tmp_path,
            _tholen_row(
                **{"ITEM DESC": "Shark vacuum, 12 inch", "REASON CODE": ";;"}
            ),
        ),
        path,
    )
    parsed = _parsing.parse_file(
        path, path.name, dsv_europe.NUEVILLE, logging.getLogger(__name__)
    )
    assert (parsed.undeclared, parsed.unreadable) == ((), {})
    first = parsed.frame.iloc[0]
    assert (first["item_desc"], first["reason_code"]) == (
        "Shark vacuum, 12 inch",
        ";;",
    )
    assert first["original_total_value"] == "1234.5"


def test_only_the_nanteuil_contact_can_send_the_generic_nueville_names() -> (
    None
):
    """`Output*` and the Nanteuil CSV names are generic, so only David may
    send them. The router quarantines another `@dsv.com` host."""
    names = (
        "Output (3).xls",
        "Output (3).csv",
        "Nanteuil Pick Slip Report 14-12-2026.csv",
    )
    for name in names:
        allowed = _helpers.decide(
            "david.laurent@fr.dsv.com", _OUTPUT_ALIAS, name
        )
        refused = _helpers.decide(
            "warehouse.newhost01@dsv.com", _OUTPUT_ALIAS, name
        )
        assert (allowed.action, refused.action) == ("load", "quarantine")
        assert not refused.resolvable


def test_only_the_two_csv_senders_can_send_the_tholen_csv() -> None:
    """The generic CSV name takes the two Tholen senders, not any host
    of the domain."""
    name = "Pick Slip Report 0112-1112 1055.csv"
    allowed = [
        _helpers.decide(sender, _THOLEN_ALIAS, name).action
        for sender in (
            "nl.sha.cs.sn.tho.out@dsv.com",
            "yolanda.esquinas@dsv.com",
        )
    ]
    refused = _helpers.decide("warehouse.prdp@dsv.com", _THOLEN_ALIAS, name)
    assert (allowed, refused.action) == (["load", "load"], "quarantine")
    assert not refused.resolvable
    assert "may not send" in refused.reason


def test_any_prefix_of_a_dropship_list_stays_out_of_d2c() -> None:
    """`SHRKON_DS_...` is a dropship list too, not a D2C pick slip."""
    decision = _helpers.decide(
        "anuj.shah@dsv.com",
        ("smarketing+dsvd2cpickslip@sharkninja.com",),
        "SHRKON_DS_DROPSHIP_PICK_LIST_08122026_1600.xlsx",
    )
    assert (decision.action, decision.resolvable) == ("quarantine", False)
