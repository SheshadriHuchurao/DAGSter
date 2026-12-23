"""Tests for the module `_costco`."""

import csv
import gzip
import io
import pathlib
from unittest import mock

import openpyxl
import pytest
from openpyxl.worksheet import worksheet

import dagster
from sharkninja.retailer_pos_returns import _constants
from sharkninja.retailer_pos_returns.assets import costco

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_config_sets_country_paths_and_partitions() -> None:
    """The configuration uses the country code in its paths and partition."""
    config = costco.Config("ca")

    assert config.sftp_dir == _constants.SFTP_ROOT_DIR / "Costco CA"
    assert config.data_set_name_start == "costco_ca"
    assert config.partitions_def.name == "retailer_pos_returns_costco_ca"


def test_parse_file_parses_csv_notices_and_items(
    tmp_path: pathlib.Path,
) -> None:
    """CSV files produce compressed notice and item data."""
    raw_file_path = tmp_path / "26-1.csv"
    raw_rows = [
        ["", "", "", "Pay Vendor:", "Vendor LLC"],
        ["", "", "", "Deduction #:", "D-1"],
        ["", "", "", "RA#:", "RA-1"],
        ["", "", "", "Date Shipped:", "2026-10-01"],
        ["", "", "", "Shipping Location:", "Toronto"],
        [],
        ["Notes"],
        [
            "Units Received",
            "Costco Item",
            "Item Description",
            "Net Cost",
            "Extended Cost",
        ],
        ["3", "123", "Widget", "12.50", "37.50"],
        [],
    ]
    with raw_file_path.open("w", encoding="utf-8", newline="") as stream:
        csv.writer(stream).writerows(raw_rows)
    context = dagster.build_asset_context(partition_key="26-1.csv")

    notice_stream, item_stream = costco._parse_file(context, raw_file_path)

    notice_rows = list(
        csv.DictReader(
            io.StringIO(gzip.decompress(notice_stream.getvalue()).decode())
        )
    )
    item_rows = list(
        csv.DictReader(
            io.StringIO(gzip.decompress(item_stream.getvalue()).decode())
        )
    )
    assert notice_rows == [
        {
            "start_row_number": "1",
            "pay_vendor": "Vendor LLC",
            "deduction_number": "D-1",
            "ra_number": "RA-1",
            "date_shipped": "2026-10-01",
            "shipping_location": "Toronto",
            "_file_name": "26-1.csv",
        }
    ]
    assert item_rows == [
        {
            "notice_start_row_number": "1",
            "item_row_number": "1",
            "units_received": "3",
            "costco_item": "123",
            "item_description": "Widget",
            "net_cost": "12.50",
            "extended_cost": "37.50",
            "_file_name": "26-1.csv",
        }
    ]


def test_parse_file_reads_xlsx(tmp_path: pathlib.Path) -> None:
    """The parser reads the first worksheet in XLSX files."""
    raw_file_path = tmp_path / "26-2.xlsx"
    workbook = openpyxl.Workbook()
    assert isinstance(workbook.active, worksheet.Worksheet)
    workbook.active.append(["", "", "", "Pay Vendor:", "Vendor LLC"])
    workbook.active.append(["", "", "", "Deduction #:", "D-2"])
    workbook.active.append(["", "", "", "RA#:", "RA-2"])
    workbook.active.append(["", "", "", "Date Shipped:", "2026-10-02"])
    workbook.active.append(["", "", "", "Shipping Location:", "Toronto"])
    workbook.create_sheet("Ignored").append(["Not the notice worksheet"])
    workbook.save(raw_file_path)
    context = dagster.build_asset_context(partition_key="26-2.xlsx")

    notice_stream, item_stream = costco._parse_file(context, raw_file_path)

    assert gzip.decompress(notice_stream.getvalue()).decode().splitlines() == [
        "start_row_number,pay_vendor,deduction_number,ra_number,"
        "date_shipped,shipping_location,_file_name",
        "1,Vendor LLC,D-2,RA-2,2026-10-02,Toronto,26-2.xlsx",
    ]
    assert gzip.decompress(item_stream.getvalue()).decode().splitlines() == [
        "notice_start_row_number,item_row_number,units_received,costco_item,"
        "item_description,net_cost,extended_cost,_file_name"
    ]


@pytest.mark.parametrize(
    ("raw_row", "expected"),
    [
        (("  a  ", None, 2, "  "), ("a", "", "2")),
        ((), ()),
    ],
)
def test_refine_row_converts_values_and_trims_empty_cells(
    raw_row: tuple[object, ...], expected: tuple[str, ...]
) -> None:
    """Rows contain stripped strings without trailing empty cells."""
    assert costco._refine_row(raw_row) == expected


@pytest.mark.parametrize(
    ("row", "row_number", "state", "expected"),
    [
        (
            (),
            1,
            costco._ParserState.NOTICE_HEADER,
            costco._ParserState.SKIPPED_MIDDLE,
        ),
        (
            (),
            1,
            costco._ParserState.ITEM_TABLE,
            costco._ParserState.BEFORE_NOTICE,
        ),
        (
            ("", "", "", "field", "value"),
            1,
            costco._ParserState.BEFORE_NOTICE,
            costco._ParserState.NOTICE_HEADER,
        ),
        (
            ("", "", "", "field"),
            1,
            costco._ParserState.BEFORE_NOTICE,
            costco._ParserState.NOTICE_HEADER,
        ),
        (
            ("", "", "", "field", "value"),
            1,
            costco._ParserState.SKIPPED_MIDDLE,
            costco._ParserState.SKIPPED_MIDDLE,
        ),
        (
            ("", "", "", "field", "value"),
            1,
            costco._ParserState.ITEM_TABLE,
            costco._ParserState.ITEM_TABLE,
        ),
    ],
)
def test_advance_state_transitions_for_current_row(
    row: tuple[str, ...],
    row_number: int,
    state: costco._ParserState,
    expected: costco._ParserState,
) -> None:
    """The parser state follows row content and the current section."""
    assert (
        costco._advance_state(mock.Mock(), row, row_number, state) == expected
    )


def test_header_parser_logs_missing_values_and_writes_notice() -> None:
    """The parser logs missing header values except for an optional RA number."""
    context = mock.Mock()
    context.partition_key = "26-3.xlsx"
    text_stream = io.StringIO()
    parser = costco._HeaderParser(context, text_stream)

    parser.parse_row(4, ("", "", "", "Pay Vendor:"))
    parser.parse_row(5, ("", "", "", "RA#:"))
    parser.parse_row(6, ("", "", "", "Shipping Location:", "Toronto"))

    context.log.warning.assert_called_once_with(
        "Missing value for field `%s` at row `%d`", "Pay Vendor:", 4
    )
    assert parser.start_row_number == 4
    rows = list(csv.DictReader(io.StringIO(text_stream.getvalue())))
    assert rows[0]["shipping_location"] == "Toronto"
    assert rows[0]["ra_number"] == ""


def test_pipe_downloads_parses_and_copies_both_datasets() -> None:
    """The Costco pipeline copies notice and item streams to Snowflake."""
    context = mock.Mock()
    context.partition_key = "26-6.xlsx"
    config = costco.Config("ca")
    raw_file_path = pathlib.Path("/tmp/26-6.xlsx")
    notice_stream = io.BytesIO(b"notices")
    item_stream = io.BytesIO(b"items")

    with (
        mock.patch.object(
            costco._common, "download_file", return_value=raw_file_path
        ) as download_mock,
        mock.patch.object(
            costco, "_parse_file", return_value=(notice_stream, item_stream)
        ) as parse_mock,
        mock.patch.object(
            costco._common, "copy_partition_to_snowflake"
        ) as copy_mock,
    ):
        costco.pipe(context, mock.Mock(), mock.Mock(), mock.Mock(), config)

    download_mock.assert_called_once_with(
        context,
        mock.ANY,
        config.sftp_dir,
        costco._common.DOWNLOAD_DIR / config.data_set_name_start,
    )
    parse_mock.assert_called_once_with(context, raw_file_path)
    assert copy_mock.call_count == 2
    assert copy_mock.call_args_list[0].args[3:] == (
        "costco_ca_deduction_notices",
        notice_stream,
    )
    assert copy_mock.call_args_list[1].args[3:] == (
        "costco_ca_items",
        item_stream,
    )
