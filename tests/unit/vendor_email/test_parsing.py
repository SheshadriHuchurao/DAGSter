"""Tests turning a delivered file into rows for its feed's table.

Each rule exists because a real vendor file breaks the obvious
implementation.
"""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

import datetime
import pathlib
from typing import Final
from unittest import mock

import pandas as pd
import pytest

import dagster
from sharkninja.vendor_email import _feeds, _parsing
from tests.unit.vendor_email import _helpers, _parsing_helpers


class TestCsv:
    """Tests reading CSV deliveries."""

    def test_maps_headers_and_reports_undeclared_and_absent(
        self, tmp_path: pathlib.Path
    ) -> None:
        """An unknown header is reported, never loaded as a column."""
        path = _parsing_helpers.write(
            tmp_path, "a.csv", b"Pick Slip,Units,Extra\nA,1,x\n"
        )
        parsed = _parsing.parse_file(
            path, "a.csv", _parsing_helpers.CSV_FEED, _parsing_helpers.LOGGER
        )
        assert list(parsed.frame.columns) == [
            "pickslip",
            "units",
            "city",
            "_row_number",
        ]
        assert parsed.frame.iloc[0].tolist() == ["A", "1", None, 1]
        assert parsed.undeclared == ("extra",)
        assert parsed.absent == ("city",)
        assert parsed.sheet is None

    def test_a_field_longer_than_the_csv_modules_default_limit_loads(
        self, tmp_path: pathlib.Path
    ) -> None:
        """`csv.reader` refuses fields over 131,072 characters by default."""
        note = "n" * 131_073
        path = _parsing_helpers.write(
            tmp_path,
            "a.csv",
            f'Pick Slip,Units,Notes\nA,1,"{note}"\n'.encode(),
        )
        parsed = _parsing.parse_file(
            path, "a.csv", _parsing_helpers.CSV_FEED, _parsing_helpers.LOGGER
        )
        assert parsed.frame.iloc[0].tolist()[:2] == ["A", "1"]

    def test_a_missing_required_header_fails_the_delivery(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A dropped column must never load as NULL on every row."""
        feed = _parsing_helpers.CSV_FEED._replace(
            columns=(
                _feeds.Column("pick_slip", name="pickslip"),
                _feeds.Column("customer_po"),
            )
        )
        path = _parsing_helpers.write(tmp_path, "a.csv", b"Pick Slip\nA\n")
        with pytest.raises(dagster.Failure, match="customer_po") as raised:
            _parsing.parse_file(path, "a.csv", feed, _parsing_helpers.LOGGER)
        assert not raised.value.allow_retries

    def test_a_shifted_header_row_fails_rather_than_loading_nulls(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A new banner line makes every header look undeclared."""
        path = _parsing_helpers.write(
            tmp_path, "a.csv", b"Pick Slip Report\nPick Slip,Units\nA,1\n"
        )
        with pytest.raises(dagster.Failure, match="required"):
            _parsing.parse_file(
                path,
                "a.csv",
                _parsing_helpers.CSV_FEED,
                _parsing_helpers.LOGGER,
            )

    def test_reads_only_the_columns_it_loads(
        self, tmp_path: pathlib.Path
    ) -> None:
        """An undeclared column is named but not held in memory. A blank
        header column is read to find out if it is decoration."""
        path = _parsing_helpers.write(
            tmp_path, "w.csv", b"Pick Slip,Notes,,Units\nA,long,,1\n"
        )
        rows = _parsing.read_rows(path, path.name, _parsing_helpers.CSV_FEED)
        assert list(rows.frame.columns) == ["Pick Slip", "Unnamed: 2", "Units"]
        assert rows.skipped == ("Notes",)
        parsed = _parsing.parse_file(
            path, "w.csv", _parsing_helpers.CSV_FEED, _parsing_helpers.LOGGER
        )
        assert parsed.undeclared == ("notes",)
        assert parsed.frame.iloc[0].tolist() == ["A", "1", None, 1]

    def test_a_skipped_header_still_collides(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Two unread headers with one reduced key fail, as read ones do."""
        path = _parsing_helpers.write(
            tmp_path, "d.csv", b"Pick Slip,Note s,Note-s\nA,B,C\n"
        )
        with pytest.raises(dagster.Failure, match="'Note s' and 'Note-s'"):
            _parsing.parse_file(
                path,
                "d.csv",
                _parsing_helpers.CSV_FEED,
                _parsing_helpers.LOGGER,
            )

    def test_reads_a_byte_order_mark_and_windows_1252(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Excel on a vendor's desktop writes either."""
        bom = _parsing_helpers.write(
            tmp_path, "b.csv", b"\xef\xbb\xbfPick Slip,City\nA,Paris\n"
        )
        latin = _parsing_helpers.write(
            tmp_path, "c.csv", b"Pick Slip,City\nA,Montr\xe9al\n"
        )
        assert (
            "pickslip"
            in _parsing.parse_file(
                bom,
                "b.csv",
                _parsing_helpers.CSV_FEED,
                _parsing_helpers.LOGGER,
            ).frame
        )
        latin_rows = _parsing.parse_file(
            latin, "c.csv", _parsing_helpers.CSV_FEED, _parsing_helpers.LOGGER
        ).frame
        assert latin_rows["city"].tolist() == ["Montréal"]

    def test_a_utf_16_file_is_read_by_its_byte_order_mark(
        self, tmp_path: pathlib.Path
    ) -> None:
        """NFI's 607 pick slip report is tab-separated UTF-16."""
        path = _parsing_helpers.write(
            tmp_path,
            "u.csv",
            "Pick Slip\tCity\nA\tMontréal\n".encode("utf-16"),
        )
        feed = _parsing_helpers.CSV_FEED._replace(delimiter="\t")
        rows = _parsing.parse_file(
            path, "u.csv", feed, _parsing_helpers.LOGGER
        ).frame
        assert rows["pickslip"].tolist() == ["A"]
        assert rows["city"].tolist() == ["Montréal"]

    def test_a_stray_windows_1252_byte_spares_the_valid_utf_8(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A UTF-8 file of BIGF held one cp1252 `ñ`. Decoding the whole
        file as cp1252 garbled its valid UTF-8 characters."""
        path = _parsing_helpers.write(
            tmp_path,
            "m.csv",
            "Pick Slip,City\nA,9\u202fAM\nB,".encode() + b"Casta\xf1eda\n",
        )
        parsed = _parsing.parse_file(
            path, "m.csv", _parsing_helpers.CSV_FEED, _parsing_helpers.LOGGER
        )
        assert parsed.frame["city"].tolist() == ["9\u202fAM", "Castañeda"]

    def test_the_fallback_only_decodes(self) -> None:
        """Encoding never goes through it."""
        error = UnicodeEncodeError("ascii", "ñ", 0, 1, "unencodable")
        with pytest.raises(UnicodeEncodeError):
            _parsing._windows_1252_bytes(error)

    def test_padded_headers_map_to_fivetrans_underscored_names(
        self, tmp_path: pathlib.Path
    ) -> None:
        """XPO pads headers, and dbt reads `_ITEM_` style columns."""
        feed = _parsing_helpers.CSV_FEED._replace(
            columns=(
                _feeds.Column("_original_total_cartons_"),
                _feeds.Column("_item_type"),
            )
        )
        path = _parsing_helpers.write(
            tmp_path,
            "x.csv",
            b'" Original Total Cartons ",_ITEM_TYPE\n5,Kit\n',
        )
        parsed = _parsing.parse_file(
            path, "x.csv", feed, _parsing_helpers.LOGGER
        )
        assert parsed.frame.iloc[0].tolist() == ["5", "Kit", 1]
        assert not parsed.undeclared

    def test_headers_that_reduce_to_one_key_fail_naming_both(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Two headers with one reduced key fail. Keeping one would drop the
        values of the other."""
        path = _parsing_helpers.write(
            tmp_path, "d.csv", b"Ship To,Ship-To\nA,B\n"
        )
        with pytest.raises(dagster.Failure, match="'Ship To' and 'Ship-To'"):
            _parsing.parse_file(
                path,
                "d.csv",
                _parsing_helpers.CSV_FEED,
                _parsing_helpers.LOGGER,
            )

    def test_blank_lines_keep_their_file_position(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A blank line is not loaded, and the rows after it keep their
        position in the file."""
        path = _parsing_helpers.write(
            tmp_path, "f.csv", b"Pick Slip,Units\nA,1\n\nB,2\n,\nC,3\n"
        )
        parsed = _parsing.parse_file(
            path, "f.csv", _parsing_helpers.CSV_FEED, _parsing_helpers.LOGGER
        )
        assert parsed.frame["pickslip"].tolist() == ["A", "B", "C"]
        assert parsed.frame["_row_number"].tolist() == [1, 3, 5]

    def test_a_row_with_more_fields_than_the_header_is_skipped(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A row with an unquoted comma is skipped and named, not loaded
        shifted. The rows after it keep their place."""
        path = _parsing_helpers.write(
            tmp_path,
            "s.csv",
            b"Pick Slip,Units,City\nA,1,X\nB,2,Note, with comma,Y\n"
            b"C,3,Z\nD,4,P,Q,R\n",
        )
        logger = mock.MagicMock()
        parsed = _parsing.parse_file(
            path, "s.csv", _parsing_helpers.CSV_FEED, logger
        )
        assert parsed.frame.values.tolist() == [
            ["A", "1", "X", 1],
            ["C", "3", "Z", 3],
        ]
        assert parsed.skipped_rows == (2, 4)
        (warning,) = logger.warning.call_args_list
        assert "s.csv" in warning.args and [2, 4] in warning.args

    def test_a_file_whose_every_row_is_overlong_is_refused(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A new unnamed column makes every row overlong. Zero rows must
        not load as if the vendor had sent an empty report."""
        path = _parsing_helpers.write(
            tmp_path, "s.csv", b"Pick Slip,Units,City\nA,1,X,9\nB,2,Y,8\n"
        )
        with pytest.raises(dagster.Failure, match="Every data row of 's.csv'"):
            _parsing.parse_file(
                path, "s.csv", _parsing_helpers.CSV_FEED, mock.MagicMock()
            )

    def test_an_overlong_first_row_does_not_shift_the_file(
        self, tmp_path: pathlib.Path
    ) -> None:
        """pandas would read a longer first row's extra fields as an
        index and shift every row after it."""
        path = _parsing_helpers.write(
            tmp_path, "s.csv", b"Pick Slip,Units,City\nB,2,x,y\nC,3,Z\n"
        )
        parsed = _parsing.parse_file(
            path, "s.csv", _parsing_helpers.CSV_FEED, _parsing_helpers.LOGGER
        )
        assert parsed.frame.values.tolist() == [["C", "3", "Z", 2]]
        assert parsed.skipped_rows == (1,)

    def test_trailing_empty_fields_do_not_make_a_row_overlong(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A trailing comma adds an empty field, and the row loads. A
        non-empty field beyond the header skips its row."""
        path = _parsing_helpers.write(
            tmp_path,
            "s.csv",
            b"Pick Slip,Units\nA1,5,\nA2,6,, \nA3,7,,x\nA4,8\n",
        )
        logger = mock.MagicMock()
        parsed = _parsing.parse_file(
            path, "s.csv", _parsing_helpers.CSV_FEED, logger
        )
        assert parsed.frame.values.tolist() == [
            ["A1", "5", None, 1],
            ["A2", "6", None, 2],
            ["A4", "8", None, 4],
        ]
        assert parsed.skipped_rows == (3,)
        (warning,) = logger.warning.call_args_list
        assert [3] in warning.args

    def test_a_row_with_fewer_fields_loads_its_leading_cells(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Missing trailing fields cannot move a value into another
        column, so the row loads with them NULL, as before."""
        path = _parsing_helpers.write(
            tmp_path, "s.csv", b"Pick Slip,Units,City\nA,1\n"
        )
        parsed = _parsing.parse_file(
            path, "s.csv", _parsing_helpers.CSV_FEED, _parsing_helpers.LOGGER
        )
        assert parsed.frame.values.tolist() == [["A", "1", None, 1]]
        assert parsed.skipped_rows == ()

    def test_an_empty_file_fails(self, tmp_path: pathlib.Path) -> None:
        """Loading nothing would delete the delivery's rows."""
        path = _parsing_helpers.write(tmp_path, "e.csv", b"")
        with pytest.raises(dagster.Failure, match="empty") as raised:
            _parsing.parse_file(
                path,
                "e.csv",
                _parsing_helpers.CSV_FEED,
                _parsing_helpers.LOGGER,
            )
        assert not raised.value.allow_retries


class TestWorkbooks:
    """Tests reading Excel deliveries."""

    def test_reads_the_named_sheet(self, tmp_path: pathlib.Path) -> None:
        """UNIS writes its rows to a sheet named `data`."""
        path = _parsing_helpers.workbook(
            tmp_path, "Data", [["Pick Slip", "Units"], ["A", 2]]
        )
        feed = _helpers.feed(
            sheets=("data",),
            columns=(_feeds.Column("pick_slip", name="pickslip"),),
        )
        parsed = _parsing.parse_file(
            path, "r.xlsx", feed, _parsing_helpers.LOGGER
        )
        assert parsed.sheet == "Data"
        assert parsed.frame["pickslip"].tolist() == ["A"]
        assert parsed.undeclared == ("units",)

    def test_banner_rows_blank_rows_and_empty_unnamed_columns(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Banners above the header, blank spacer rows
        and a blank-header empty column are not data, and a row keeps
        its position in the sheet."""
        path = _parsing_helpers.workbook(
            tmp_path,
            "Report",
            [
                ["Pick Slip Status Report"],
                ["Generated 2026-10-07"],
                ["Pick Slip", None, "Units"],
                ["A", None, 1],
                [None, None, None],
                ["B", None, 2],
            ],
        )
        feed = _helpers.feed(
            header_row=2,
            columns=(
                _feeds.Column("pick_slip", name="pickslip"),
                _feeds.Column("units", "NUMBER(38,0)"),
            ),
        )
        parsed = _parsing.parse_file(
            path, "r.xlsx", feed, _parsing_helpers.LOGGER
        )
        assert parsed.frame["pickslip"].tolist() == ["A", "B"]
        assert parsed.frame["_row_number"].tolist() == [1, 3]
        assert not parsed.undeclared

    def test_a_sheet_with_no_cells_is_a_delivery_of_zero_rows(
        self, tmp_path: pathlib.Path
    ) -> None:
        """DSV's pick slip report is often a workbook whose one sheet has
        no cells at all: nothing to load, not a changed layout."""
        path = _parsing_helpers.workbook(tmp_path, "Data", [])
        logger = mock.MagicMock()
        parsed = _parsing.parse_file(path, "r.xlsx", _helpers.feed(), logger)
        assert list(parsed.frame.columns) == [
            "pickslip",
            "units",
            "_row_number",
        ]
        assert parsed.frame.empty
        assert (parsed.undeclared, parsed.absent, parsed.unreadable) == (
            (),
            (),
            {},
        )
        assert any(
            "no cells" in call.args[0] and "r.xlsx" in call.args
            for call in logger.info.call_args_list
        )

    def test_a_sheet_with_headers_but_not_the_required_ones_fails(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Only a sheet with no cells at all is an empty delivery."""
        path = _parsing_helpers.workbook(tmp_path, "Data", [["Notes"]])
        with pytest.raises(dagster.Failure, match="required"):
            _parsing.parse_file(
                path, "r.xlsx", _helpers.feed(), _parsing_helpers.LOGGER
            )

    def test_an_excel_date_in_a_text_column_is_written_as_fivetran_did(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Fivetran wrote a date cell in a text column as ISO 8601 UTC. A
        typed column still reads the cell as a date."""
        moment = datetime.datetime(2026, 10, 2, 16, 9, 22)
        path = _parsing_helpers.workbook(
            tmp_path,
            "Data",
            [
                ["Pick Slip", "Note", "Shipped At"],
                [moment, datetime.time(8, 53, 32), moment],
                ["A", datetime.datetime(2025, 4, 9), None],
            ],
        )
        feed = _helpers.feed(
            columns=(
                _feeds.Column("pick_slip", name="pickslip"),
                _feeds.Column("note"),
                _feeds.Column("shipped_at", "TIMESTAMP_NTZ"),
            ),
        )
        parsed = _parsing.parse_file(
            path, "r.xlsx", feed, _parsing_helpers.LOGGER
        )
        assert parsed.frame.iloc[:, :3].values.tolist() == [
            [
                "2026-10-02T16:09:22Z",
                "1899-12-31T08:53:32Z",
                "2026-10-02 16:09:22.000000",
            ],
            ["A", "2025-04-09T00:00:00Z", None],
        ]
        assert not parsed.unreadable

    def test_an_excel_datetime_loads_as_utc(
        self, tmp_path: pathlib.Path
    ) -> None:
        """An Excel datetime cell has no zone, so a zoned column reads it
        as UTC, keeping its milliseconds."""
        path = _parsing_helpers.workbook(
            tmp_path,
            "Data",
            [
                ["Pick Slip", "Shipped At"],
                ["A", datetime.datetime(2026, 9, 18, 23, 21, 7, 999000)],
            ],
        )
        feed = _helpers.feed(
            columns=(
                _feeds.Column("pick_slip", name="pickslip"),
                _feeds.Column("shipped_at", "TIMESTAMP_TZ"),
            ),
        )
        parsed = _parsing.parse_file(
            path, "r.xlsx", feed, _parsing_helpers.LOGGER
        )
        assert parsed.frame["shipped_at"].tolist() == [
            "2026-09-18T23:21:07.999000+00:00"
        ]
        assert not parsed.unreadable

    def test_an_excel_error_cell_is_unreadable_not_nan_text(
        self, tmp_path: pathlib.Path
    ) -> None:
        """pandas reads an error cell such as `#REF!` as NaN, which must
        not load as `nan`."""
        path = _parsing_helpers.workbook(
            tmp_path, "Data", [["Pick Slip", "City"], ["A", "#REF!"]]
        )
        parsed = _parsing.parse_file(
            path,
            "r.xlsx",
            _parsing_helpers.CSV_FEED._replace(file_format="xlsx"),
            _parsing_helpers.LOGGER,
        )
        assert parsed.frame["city"].tolist() == [None]
        assert parsed.unreadable == {"city": 1}

    @pytest.mark.parametrize(
        ("cells", "expected"),
        [
            # Motivational's FedEx barcodes hold control characters.
            (["[)>_x001E_01_x001D_02"], ["[)>\x1e01\x1d02"]),
            # An escaped `_` keeps the literal text `_x001E_` literal.
            (["_x005F_x001E_ a_x005F_b"], ["_x001E_ a_b"]),
            # Number cells keep their type: `42`, not `42.0`.
            ([42, 3.5], ["42", "3.5"]),
            # Half a surrogate pair cannot be written as UTF-8.
            (["_xD83D__xDE00_ _x0000_"], ["_xD83D__xDE00_ _x0000_"]),
        ],
    )
    def test_only_control_character_escapes_are_decoded(
        self, tmp_path: pathlib.Path, cells: list[object], expected: list[str]
    ) -> None:
        """xlsx stores a control character as `_x001E_`; Fivetran decoded it."""
        path = _parsing_helpers.workbook(
            tmp_path,
            "Data",
            [["Pick Slip", "City"], *(["A", c] for c in cells)],
        )
        parsed = _parsing.parse_file(
            path,
            "r.xlsx",
            _parsing_helpers.CSV_FEED._replace(file_format="xlsx"),
            _parsing_helpers.LOGGER,
        )
        assert parsed.frame["city"].tolist() == expected

    def test_whitespace_headers_are_blank_not_colliding(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Two whitespace-only headers are decoration, as empty ones are,
        in a sheet and in a CSV."""
        book = _parsing_helpers.workbook(
            tmp_path, "Data", [["Pick Slip", " ", "  "], ["A", None, None]]
        )
        csv = _parsing_helpers.write(
            tmp_path, "w.csv", b"Pick Slip, ,  \nA,,\n"
        )
        for path, feed in (
            (book, _parsing_helpers.CSV_FEED._replace(file_format="xlsx")),
            (csv, _parsing_helpers.CSV_FEED),
        ):
            parsed = _parsing.parse_file(
                path, path.name, feed, _parsing_helpers.LOGGER
            )
            assert parsed.frame["pickslip"].tolist() == ["A"]
            assert not parsed.undeclared

    def test_a_skipped_column_does_not_shift_a_blank_header(
        self, tmp_path: pathlib.Path
    ) -> None:
        """An undeclared column before an empty and a whitespace header."""
        path = _parsing_helpers.write(
            tmp_path, "w.csv", b"Notes,Pick Slip,, \nn,A,,\n"
        )
        parsed = _parsing.parse_file(
            path, path.name, _parsing_helpers.CSV_FEED, _parsing_helpers.LOGGER
        )
        assert parsed.frame["pickslip"].tolist() == ["A"]
        assert parsed.undeclared == ("notes",)


class TestFormatSniffing:
    """The file's bytes win over its extension."""

    def test_recognises_each_kind(self, tmp_path: pathlib.Path) -> None:
        """Zip, OLE2, markup and text are told apart by magic bytes."""
        cases = {
            "xlsx": b"PK\x03\x04rest",
            "xls": b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1rest",
            "markup": b"\xef\xbb\xbf  <html><table>",
            "text": b"a,b\n1,2\n",
            "empty": b"\xef\xbb\xbf \r\n",
            "empty_long": b" " * 70_000,
            "text_after_blank_head": b" " * 600 + b"a,b",
        }
        for kind, content in cases.items():
            assert (
                _parsing.sniff(_parsing_helpers.write(tmp_path, kind, content))
                == kind.split("_", maxsplit=1)[0]
            )

    def test_an_html_export_named_xls_fails_clearly(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Oracle report exports are often HTML with an .xls name."""
        path = _parsing_helpers.write(
            tmp_path, "r.xls", b"<html><table></table></html>"
        )
        with pytest.raises(dagster.Failure, match="HTML or XML"):
            _parsing.read_rows(
                path, path.name, _helpers.feed(file_format="xls")
            )

    def test_a_workbook_where_csv_was_declared_fails(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A feed changing format must stop, not mis-parse."""
        path = _parsing_helpers.write(tmp_path, "r.csv", b"PK\x03\x04rest")
        with pytest.raises(dagster.Failure, match="declared csv"):
            _parsing.read_rows(path, path.name, _parsing_helpers.CSV_FEED)

    def test_text_where_a_workbook_was_declared_fails(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The reverse mislabel is as likely."""
        path = _parsing_helpers.write(tmp_path, "r.xlsx", b"a,b\n1,2\n")
        with pytest.raises(dagster.Failure, match="declared xlsx"):
            _parsing.read_rows(path, path.name, _helpers.feed())

    def test_a_biff_file_named_xlsx_is_read_with_xlrd(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Barrett sends both formats. The bytes choose the engine."""
        path = _parsing_helpers.write(
            tmp_path, "r.xlsx", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1x"
        )
        feed = _helpers.feed(sheets=("data",))
        rows = pd.DataFrame({"Pick Slip": ["A"]})
        with mock.patch.object(_parsing.pd, "ExcelFile") as excel:
            workbook = excel.return_value.__enter__.return_value
            workbook.sheet_names = ["Data"]
            workbook.parse.return_value = rows
            frame, sheet, *_ = _parsing.read_rows(path, path.name, feed)
        assert excel.call_args.kwargs["engine"] == "xlrd"
        assert workbook.parse.call_args.kwargs["sheet_name"] == "Data"
        assert (sheet, frame.equals(rows)) == ("Data", True)


_FIXTURES: Final = pathlib.Path(__file__).parent / "fixtures"
_XLS_FEED: Final = _helpers.feed(
    file_format="xls",
    columns=(
        _feeds.Column("pick_slip", name="pickslip"),
        _feeds.Column("units", "NUMBER(38,0)"),
        _feeds.Column("weight", "FLOAT"),
        _feeds.Column("ship_date", "DATE"),
    ),
)


class TestBiffWorkbooks:
    """Tests real `.xls` files that xlwt wrote, read with no mocks."""

    def test_numbers_dates_and_headers_load(self) -> None:
        """Excel stores 12 as 12.0 and a date as a serial number."""
        path = _FIXTURES / "pick_slips.xls"
        parsed = _parsing.parse_file(
            path, path.name, _XLS_FEED, _parsing_helpers.LOGGER
        )
        assert parsed.sheet == "Data"
        assert parsed.frame.drop(columns="_row_number").to_dict("list") == {
            "pickslip": ["P1", "P2"],
            "units": ["3", "12"],
            "weight": ["1.5", "0.25"],
            "ship_date": ["2026-10-07", "2026-10-08"],
        }
        assert (parsed.unreadable, parsed.undeclared) == ({}, ())

    def test_a_repeated_header_is_refused(self) -> None:
        """`Pick Slip` and `PICK SLIP` reduce to one key."""
        path = _FIXTURES / "repeated_header.xls"
        with pytest.raises(dagster.Failure, match="both reduce to"):
            _parsing.parse_file(
                path, path.name, _XLS_FEED, _parsing_helpers.LOGGER
            )

    def test_a_workbook_is_opened_once(self, tmp_path: pathlib.Path) -> None:
        """The sheet is read from the workbook already open to list its
        sheets, not by opening and decompressing the file again."""
        path = _parsing_helpers.workbook(
            tmp_path, "Data", [["Pick Slip"], ["A"]]
        )
        with mock.patch.object(
            _parsing.pd, "read_excel", side_effect=AssertionError("reopened")
        ):
            frame, sheet, *_ = _parsing.read_rows(
                path, path.name, _helpers.feed()
            )
        assert (sheet, frame["Pick Slip"].tolist()) == ("Data", ["A"])


class TestCoercion:
    """Tests typing cells against the declared columns."""

    def test_numbers(self) -> None:
        """Thousands separators are removed. Text that is not a number is
        counted."""
        values, bad = _parsing.coerce(
            pd.Series(["1,234", "12.0", "abc", ""]), "NUMBER(38,0)", False
        )
        assert (values.tolist(), bad) == (["1234", "12", None, None], 1)
        floats, _ = _parsing.coerce(pd.Series(["12.5"]), "FLOAT", False)
        assert floats.tolist() == ["12.5"]

    def test_a_decimal_comma_is_unreadable_not_rescaled(self) -> None:
        """`1,5` is one and a half with a decimal comma. Removing the comma
        would load 15, so only exact thousands groups are read."""
        floats, bad = _parsing.coerce(
            pd.Series(["1,5", "1.234,56", "1,234.56", "-1,234,567", "12,34"]),
            "FLOAT",
            False,
        )
        assert (floats.tolist(), bad) == (
            [None, None, "1234.56", "-1234567.0", None],
            3,
        )
        whole, bad = _parsing.coerce(
            pd.Series(["1,5", "1,234", "+12,345,678", "1,2345"]),
            "NUMBER(38,0)",
            False,
        )
        assert (whole.tolist(), bad) == ([None, "1234", "12345678", None], 2)

    def test_non_finite_and_fractional_integers_are_unreadable(self) -> None:
        """`inf` and `12.5` in a whole-number column are NULL and counted."""
        values, bad = _parsing.coerce(
            pd.Series(["inf", "-Infinity", "nan", "12.5", "7"]),
            "NUMBER(38,0)",
            False,
        )
        assert (values.tolist(), bad) == ([None, None, None, None, "7"], 4)
        floats, bad = _parsing.coerce(
            pd.Series(["inf", "1.5"]), "FLOAT", False
        )
        assert (floats.tolist(), bad) == ([None, "1.5"], 1)

    def test_long_float_text_rounds_to_the_nearest_double(self) -> None:
        """A text cell with more digits than a double holds loads the
        nearest double, as Fivetran loaded it; `1_0` and `١٢` are not
        numbers."""
        floats, bad = _parsing.coerce(
            pd.Series(
                ["474.587333733373337333733373337333733373", "1_0", "١٢"]
            ),
            "FLOAT",
            False,
        )
        assert (floats.tolist(), bad) == (["474.5873337333733", None, None], 2)

    def test_dates_and_timestamps(self) -> None:
        """openpyxl hands dates over as `YYYY-MM-DD HH:MM:SS` text."""
        dates, _ = _parsing.coerce(
            pd.Series(["2026-10-06 00:00:00"]), "DATE", False
        )
        moments, _ = _parsing.coerce(
            pd.Series(["2026-10-06 14:05:00"]), "TIMESTAMP_NTZ", False
        )
        assert dates.tolist() == ["2026-10-06"]
        assert moments.tolist() == ["2026-10-06 14:05:00.000000"]

    @pytest.mark.parametrize(
        "sql_type", ["DATE", "TIMESTAMP_NTZ", "TIMESTAMP_TZ"]
    )
    def test_sentinel_dates_past_pandas_range_load(
        self, sql_type: str
    ) -> None:
        """`9999-12-31` and `1600-01-01` are real values pandas' nanosecond
        timestamps cannot hold, from text or an Excel cell."""
        cells = pd.Series(
            [
                "9999-12-31",
                "12/31/9999",
                "1600-01-01",
                datetime.datetime(9999, 12, 31),
                "0001-01-01",
            ]
        )
        moments, bad = _parsing.coerce(cells, sql_type, False)
        assert bad == 0
        assert [moment[:10] for moment in moments] == [
            "9999-12-31",
            "9999-12-31",
            "1600-01-01",
            "9999-12-31",
            "0001-01-01",
        ]

    def test_an_offset_in_an_ntz_column_keeps_the_wall_time(self) -> None:
        """The offset is dropped, as Snowflake casts `...Z` to TIMESTAMP_NTZ."""
        moments, bad = _parsing.coerce(
            pd.Series(["2026-09-18T23:21:07Z", "2026-01-05T08:15:00.5-07:00"]),
            "TIMESTAMP_NTZ",
            False,
        )
        assert (moments.tolist(), bad) == (
            ["2026-09-18 23:21:07.000000", "2026-01-05 08:15:00.500000"],
            0,
        )

    def test_iso_with_a_t_and_a_fraction_keeps_the_fraction(self) -> None:
        """XPO writes `2026-07-30T15:15:45.407`. Fivetran kept the
        milliseconds, so neither type drops them."""
        cells = pd.Series(["2026-07-30T15:15:45.407", "2026-07-30T15:15:45"])
        naive, bad_naive = _parsing.coerce(cells, "TIMESTAMP_NTZ", False)
        zoned, bad_zoned = _parsing.coerce(cells, "TIMESTAMP_TZ", True)
        assert (naive.tolist(), bad_naive) == (
            ["2026-07-30 15:15:45.407000", "2026-07-30 15:15:45.000000"],
            0,
        )
        assert (zoned.tolist(), bad_zoned) == (
            [
                "2026-07-30T15:15:45.407000+00:00",
                "2026-07-30T15:15:45.000000+00:00",
            ],
            0,
        )

    def test_zoned_timestamps_keep_their_offset_and_naive_ones_are_utc(
        self,
    ) -> None:
        """A naive value is UTC and an explicit offset stays, as Fivetran
        stored them. The text always names its offset."""
        moments, bad = _parsing.coerce(
            pd.Series(
                [
                    "2026-09-18 23:21:07.999000",
                    "10/07/2026 9:30 AM",
                    "2026-01-05T08:15:00-07:00",
                    "2026-09-18T23:21:07Z",
                    "2026-09-18 23:21:07 PDT",
                    "",
                ]
            ),
            "TIMESTAMP_TZ",
            False,
        )
        assert (moments.tolist(), bad) == (
            [
                "2026-09-18T23:21:07.999000+00:00",
                "2026-10-07T09:30:00.000000+00:00",
                "2026-01-05T08:15:00.000000-07:00",
                "2026-09-18T23:21:07.000000+00:00",
                None,
                None,
            ],
            1,
        )

    def test_zoned_timestamps_follow_the_feeds_day_order(self) -> None:
        """A naive cell in the other order is unreadable, as for NTZ."""
        moments, bad = _parsing.coerce(
            pd.Series(["13/03/2026 10:00", "10/03/2026 10:00"]),
            "TIMESTAMP_TZ",
            False,
        )
        assert (moments.tolist(), bad) == (
            [None, "2026-10-03T10:00:00.000000+00:00"],
            1,
        )

    def test_day_first_is_per_feed(self) -> None:
        """EMEA vendors write day first. US vendors write month first."""
        day_first, _ = _parsing.coerce(pd.Series(["07/10/2026"]), "DATE", True)
        month_first, _ = _parsing.coerce(
            pd.Series(["07/10/2026"]), "DATE", False
        )
        assert (day_first.tolist(), month_first.tolist()) == (
            ["2026-10-07"],
            ["2026-07-10"],
        )

    def test_ambiguous_dates_never_swap_within_a_column(self) -> None:
        """`13/03` cannot be month-first, so it is unreadable rather than
        read day-first beside a month-first `10/03`."""
        month_first, bad = _parsing.coerce(
            pd.Series(["10/03/2026", "13/03/2026", ""]), "DATE", False
        )
        assert (month_first.tolist(), bad) == (["2026-10-03", None, None], 1)
        day_first, bad = _parsing.coerce(
            pd.Series(["10/03/2026", "13/03/2026"]), "DATE", True
        )
        assert (day_first.tolist(), bad) == (["2026-03-10", "2026-03-13"], 0)

    def test_iso_and_the_feeds_order_mix_safely(self) -> None:
        """Typed Excel cells arrive as ISO text beside typed-in dates."""
        moments, bad = _parsing.coerce(
            pd.Series(
                ["2026-10-06 14:05:00", "10/07/2026 9:30 AM", "10/08/2026"]
            ),
            "TIMESTAMP_NTZ",
            False,
        )
        assert (moments.tolist(), bad) == (
            [
                "2026-10-06 14:05:00.000000",
                "2026-10-07 09:30:00.000000",
                "2026-10-08 00:00:00.000000",
            ],
            0,
        )

    def test_whole_numbers_keep_every_digit(self) -> None:
        """A blank cell once made the column float64 and changed the
        last digit of an identifier past 2**53."""
        values, bad = _parsing.coerce(
            pd.Series(["12345678901234567", "", "7", "1e3", "-0"]),
            "NUMBER(38,0)",
            False,
        )
        assert (values.tolist(), bad) == (
            ["12345678901234567", None, "7", "1000", "0"],
            0,
        )

    def test_whole_numbers_too_large_for_the_column_are_unreadable(
        self,
    ) -> None:
        """39 digits would fail the whole COPY. A huge exponent must not be
        expanded, even one past the decimal context's range."""
        values, bad = _parsing.coerce(
            pd.Series(
                [
                    "1" * 39,
                    "1e999999999",
                    "1e9999999999999999999",
                    "1e-9999999999999999999",
                    "9" * 38,
                ]
            ),
            "NUMBER(38,0)",
            False,
        )
        assert (values.tolist(), bad) == (
            [None, None, None, None, "9" * 38],
            4,
        )

    def test_text_is_kept_as_sent_and_blank_is_null(self) -> None:
        """Only an empty cell becomes NULL: a whitespace-only one is text
        the vendor sent, which Fivetran kept (DSV's `' '` cells)."""
        values, bad = _parsing.coerce(
            pd.Series(["  x ", "", "-", " ", "\t"]), "VARCHAR", False
        )
        assert (values.tolist(), bad) == (["  x ", None, "-", " ", "\t"], 0)

    def test_date_and_time_cells_in_a_text_column(self) -> None:
        """A date cell is midnight, and a time cell is on Excel's day zero,
        1899-12-31, as Fivetran wrote them. A fraction is kept."""
        values, bad = _parsing.coerce(
            pd.Series(
                [
                    datetime.datetime(2026, 10, 2, 16, 9, 22),
                    datetime.datetime(2026, 10, 2, 16, 9, 22, 500000),
                    datetime.date(2025, 4, 9),
                    datetime.time(8, 53, 32),
                    "2026-10-02 16:09:22",
                    12,
                ]
            ),
            "VARCHAR",
            False,
        )
        assert (values.tolist(), bad) == (
            [
                "2026-10-02T16:09:22Z",
                "2026-10-02T16:09:22.500000Z",
                "2025-04-09T00:00:00Z",
                "1899-12-31T08:53:32Z",
                "2026-10-02 16:09:22",
                "12",
            ],
            0,
        )

    @pytest.mark.parametrize(
        "sql_type",
        ("NUMBER(38,0)", "FLOAT", "DATE", "TIMESTAMP_NTZ", "TIMESTAMP_TZ"),
    )
    def test_whitespace_in_a_typed_column_is_null_not_unreadable(
        self, sql_type: str
    ) -> None:
        """A typed cell holding only spaces has no value to misread."""
        values, bad = _parsing.coerce(pd.Series([" ", ""]), sql_type, False)
        assert (values.tolist(), bad) == ([None, None], 0)

    def test_a_whitespace_only_text_cell_loads_from_a_file(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Kept through the whole parse, while a row holding nothing but
        whitespace is still not a row."""
        path = _parsing_helpers.write(
            tmp_path, "w.csv", b"Pick Slip,Units,City\nA,1, \n , , \n"
        )
        parsed = _parsing.parse_file(
            path, "w.csv", _parsing_helpers.CSV_FEED, _parsing_helpers.LOGGER
        )
        assert parsed.frame.iloc[:, :3].values.tolist() == [["A", "1", " "]]
