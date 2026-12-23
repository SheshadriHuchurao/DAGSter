"""In this module are tests for reading a Metro report."""

import pathlib
from typing import Final
from unittest import mock

import pandas as pd
import pytest

from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    report,
)

_PREAMBLE: Final = (
    "\ufeffCycle count form - Metro RTL,,,,,,,,,,\r\n"
    ",,,,,,,,,,\r\n"
    ",,,,,,,,,,\r\n"
    ",,,,Metro RTL,,,,MBI,,\r\n"
)
_RTL_HEADER: Final = (
    "Item #,Location,Whs,Date,Book qty,Count,Discrepancy,"
    "MBI qty,MBI disc,Unit $,Discrepancy $\r\n"
)
_OLD_INVENTORY_HEADER: Final = (
    "Code,CustomerName,Invt Lev1,Velocity (A/B/C),Invt Lev2,Item Des1,"
    "OnHandQty,On Rcpt Qty,On Ord Qty,AVAIL_QTY,HoldCode,Hold Non Ship Qty,"
    "Item UPC,Loc Code,ReceiptDate,Lot Code,ExpiryDate\n"
)
_NEW_INVENTORY_HEADER: Final = (
    '"Code","CustomerName","Facility","Item#","Velocity (A/B/C)",'
    '"Date Code","Item Des1","OnHandQty","AVAIL_QTY","HoldCode","Item UPC",'
    '"Loc Code","ReceiptDate","Lot Code","ExpiryDate","#Cartons",'
    '"#Pallets","GTIN"\n'
)


def _read(
    tmp_path: pathlib.Path,
    content: str,
    config: metro_constants.MetroReportConfig,
    encoding: str = "utf-8",
) -> pd.DataFrame:
    """One report written to disk and read back."""
    file_path = tmp_path / "report.csv"
    file_path.write_bytes(content.encode(encoding))
    return report.read_report(mock.Mock(), file_path, config)


def test_a_cycle_count_is_read_from_below_its_preamble(
    tmp_path: pathlib.Path,
) -> None:
    """The header is on the fifth row, under a title and a banner."""
    frame = _read(
        tmp_path,
        _PREAMBLE + _RTL_HEADER + "FS605C,,METRO,12-Jun-26,0,0,0,,,,\r\n",
        metro_constants.RTL_CYCLECOUNT_CONFIG,
    )

    assert list(frame.columns) == list(
        metro_constants.RTL_CYCLECOUNT_CONFIG.columns
    )
    assert frame.iloc[0]["item"] == "FS605C"
    assert frame.iloc[0]["date"] == "12-Jun-26"
    assert frame.iloc[0]["count"] == "0"


def test_a_shorter_preamble_is_still_skipped(tmp_path: pathlib.Path) -> None:
    """Some files carry only the banner above the header."""
    frame = _read(
        tmp_path,
        "\ufeff,,,,Metro RTL,,,,MBI,,\r\n"
        + _RTL_HEADER
        + "HB150C,40-057-10,METRO,13-Feb-26,21,17,-4,,,,\r\n",
        metro_constants.RTL_CYCLECOUNT_CONFIG,
    )

    assert list(frame.columns) == list(
        metro_constants.RTL_CYCLECOUNT_CONFIG.columns
    )
    assert frame.iloc[0]["item"] == "HB150C"


def test_a_file_without_the_header_fails(tmp_path: pathlib.Path) -> None:
    """Loading a data row as the header would load every value as NULL."""
    with pytest.raises(ValueError, match="starts with `item #`"):
        _read(
            tmp_path,
            _PREAMBLE + "FS605C,,METRO,12-Jun-26,0,0,0,,,,\r\n",
            metro_constants.RTL_CYCLECOUNT_CONFIG,
        )


def test_the_dollar_columns_do_not_collide(tmp_path: pathlib.Path) -> None:
    """`Discrepancy` and `Discrepancy $` stay two columns."""
    frame = _read(
        tmp_path,
        _PREAMBLE + _RTL_HEADER + "A,L,METRO,1-Jan-26,5,4,-1,,,2.5,-2.5\r\n",
        metro_constants.RTL_CYCLECOUNT_CONFIG,
    )

    assert frame.iloc[0]["discrepancy"] == "-1"
    assert frame.iloc[0]["discrepancy_dollars"] == "-2.5"
    assert frame.iloc[0]["unit_dollars"] == "2.5"


def test_the_old_inventory_shape_is_read(tmp_path: pathlib.Path) -> None:
    """Tests the shape delivered before February 2025."""
    config = metro_constants.INVENTORY_CONFIG
    frame = _read(
        tmp_path,
        _OLD_INVENTORY_HEADER + "SNJ,Shark,1,C,2,desc," + "1," * 10 + "\n",
        config,
    )

    assert tuple(frame.columns) == config.header.shapes[0]
    assert config.shape_of(list(frame.columns)) == config.header.shapes[0]


def test_the_new_inventory_shape_is_read(tmp_path: pathlib.Path) -> None:
    """Tests the shape delivered since February 2025."""
    config = metro_constants.INVENTORY_CONFIG
    row = '"SNJ","Shark","Q19","NC301C","C","4524","ICE",14,14,"AV",' + (
        '"622","10-077-10","\\N","","",14,1,"\\N"\n'
    )
    frame = _read(tmp_path, _NEW_INVENTORY_HEADER + row, config)

    assert tuple(frame.columns) == config.header.shapes[1]
    assert frame.iloc[0]["item"] == "NC301C"
    # `\N` and a blank are NULL, as the deprecated load had them.
    assert frame[["receipt_date", "lot_code", "gtin"]].isna().all(axis=None)


def test_spaces_are_trimmed_as_the_deprecated_load_trimmed(
    tmp_path: pathlib.Path,
) -> None:
    """It rewrote the CSV before `TRIM_SPACE`, so only a value that got
    quoted, having a quote or comma, kept its spaces."""
    frame = _read(
        tmp_path,
        _NEW_INVENTORY_HEADER
        + '"SNJ","Shark","Q19","AZ4000C","C","2824"," UPRIGHT VACUUM ",'
        + '1,1,"AV","622"," 10-077-10","2025","   ","",14,1,"\\N"\n'
        + '"SNJ","Shark","Q19","CW70030C","C","4124"," 12"" FRY PAN",'
        + '1,1,"AV","622","SS001","2025","","",1,1,"\\N"\n',
        metro_constants.INVENTORY_CONFIG,
    )

    assert list(frame["item_des_1"]) == ["UPRIGHT VACUUM", ' 12" FRY PAN']
    assert frame.iloc[0]["loc_code"] == "10-077-10"
    assert frame.iloc[0]["lot_code"] == ""
    assert pd.isna(frame.iloc[1]["lot_code"])


def test_a_windows_1252_file_is_read(tmp_path: pathlib.Path) -> None:
    """Tests the fallback for a file that is not UTF-8."""
    frame = _read(
        tmp_path,
        _OLD_INVENTORY_HEADER
        + "SNJ,Shark,1,C,2,caf\u00e9,"
        + "1," * 10
        + "\n",
        metro_constants.INVENTORY_CONFIG,
        encoding="windows-1252",
    )

    assert frame.iloc[0]["item_des_1"] == "caf\u00e9"


def test_a_header_only_file_reads_as_an_empty_frame(
    tmp_path: pathlib.Path,
) -> None:
    """A day with nothing counted is an empty load, not an error."""
    frame = _read(
        tmp_path,
        _PREAMBLE + _RTL_HEADER,
        metro_constants.RTL_CYCLECOUNT_CONFIG,
    )

    assert frame.empty
    assert list(frame.columns) == list(
        metro_constants.RTL_CYCLECOUNT_CONFIG.columns
    )


def test_nulls_are_the_deprecated_loads(tmp_path: pathlib.Path) -> None:
    """The deprecated pipeline read with pandas' NULL markers (so `NA` in a
    location is NULL in its table), and Snowflake then NULLed `\\N`."""
    frame = _read(
        tmp_path,
        _PREAMBLE + _RTL_HEADER + "CN302CCO,NA,METHYM,\\N,,N/A,0,x,,,\r\n",
        metro_constants.RTL_CYCLECOUNT_CONFIG,
    )

    row = frame.iloc[0]
    assert row[["location", "date", "book_qty", "count"]].isna().all()
    assert list(row[["item", "whs", "discrepancy", "mbi_qty"]]) == [
        "CN302CCO",
        "METHYM",
        "0",
        "x",
    ]


def test_the_header_is_matched_whatever_its_case(
    tmp_path: pathlib.Path,
) -> None:
    """A header sent in another case must not NULL its column."""
    config = metro_constants.INVENTORY_CONFIG
    frame = _read(
        tmp_path,
        _OLD_INVENTORY_HEADER.upper()
        + "SNJ,Shark,1,C,2,desc,"
        + "1," * 10
        + "\n",
        config,
    )

    assert tuple(frame.columns) == config.header.shapes[0]


def test_a_value_past_the_header_fails_the_read(
    tmp_path: pathlib.Path,
) -> None:
    """An unquoted comma would otherwise drop or shift a value silently."""
    with pytest.raises(ValueError, match="more than the header's 11"):
        _read(
            tmp_path,
            _PREAMBLE
            + _RTL_HEADER
            + "FS605C,,METRO,12-Jun-26,0,0,0,,,,\r\n"
            + "HD400,HOOK, LEFT,METRO,12-Jun-26,0,0,0,,,,\r\n",
            metro_constants.RTL_CYCLECOUNT_CONFIG,
        )


def test_a_row_wider_than_the_header_fails_even_if_its_extra_is_empty(
    tmp_path: pathlib.Path,
) -> None:
    """A trailing empty field cannot be told apart from a shifted row."""
    with pytest.raises(ValueError, match="Row 6 of"):
        _read(
            tmp_path,
            _PREAMBLE + _RTL_HEADER + "FS605C,,METRO,12-Jun-26,0,0,0,,,,,\r\n",
            metro_constants.RTL_CYCLECOUNT_CONFIG,
        )


@pytest.mark.parametrize(
    "header",
    ["Discrepancy $", "Discrepancy$", "Discrepancy  $", "DISCREPANCY $ "],
)
def test_a_dollar_header_is_renamed_whatever_its_spacing(header: str) -> None:
    """A respaced `Discrepancy $` must not fall back to `discrepancy`."""
    assert (
        report.column_name(header, metro_constants.RTL_CYCLECOUNT_CONFIG)
        == "discrepancy_dollars"
    )


def test_two_headers_naming_one_column_fail_the_read(
    tmp_path: pathlib.Path,
) -> None:
    """One would otherwise load into the other's place."""
    with pytest.raises(ValueError, match=r"name \['item'\]"):
        _read(
            tmp_path,
            _PREAMBLE
            + _RTL_HEADER.replace("Location", "ITEM#")
            + "FS605C,x,METRO,12-Jun-26,0,0,0,,,,\r\n",
            metro_constants.RTL_CYCLECOUNT_CONFIG,
        )


def test_a_header_delivered_twice_fails_the_read(
    tmp_path: pathlib.Path,
) -> None:
    """pandas would rename the second copy and one column would be lost."""
    with pytest.raises(ValueError, match=r"name \['item'\]"):
        _read(
            tmp_path,
            _PREAMBLE
            + _RTL_HEADER.replace("Location", "Item #")
            + "FS605C,x,METRO,12-Jun-26,0,0,0,,,,\r\n",
            metro_constants.RTL_CYCLECOUNT_CONFIG,
        )


def test_the_file_is_read_from_disk_once(tmp_path: pathlib.Path) -> None:
    """Decoding, the header search, the width check and pandas share one
    read."""
    file_path = tmp_path / "report.csv"
    file_path.write_text(
        _PREAMBLE + _RTL_HEADER + "A,,METRO,1-Jan-26,,,,,,,\r\n"
    )

    read_once = pathlib.Path.read_bytes
    with mock.patch.object(
        pathlib.Path, "read_bytes", autospec=True, side_effect=read_once
    ) as read_bytes, mock.patch.object(
        report.pd, "read_csv", wraps=report.pd.read_csv
    ) as read_csv:
        report.read_report(
            mock.Mock(), file_path, metro_constants.RTL_CYCLECOUNT_CONFIG
        )

    assert read_bytes.call_count == 1
    assert not isinstance(read_csv.call_args.args[0], pathlib.Path)
