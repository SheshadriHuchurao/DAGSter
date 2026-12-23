"""Tests what the parser refuses and how it names the file. A fault in
the parser's own code is never taken for bad vendor data."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

import io
import pathlib
import zipfile
from collections.abc import Callable
from typing import Final
from unittest import mock

import pytest

import dagster
from sharkninja.vendor_email import _feeds, _parsing
from tests.unit.vendor_email import _helpers, _parsing_helpers


class TestUnreadableContent:
    """Tests that a file whose bytes no reader can read is refused for
    good, never retried: every retry would read the same bytes."""

    @staticmethod
    def _refused(call: Callable[[], object], name: str) -> None:
        """Asserts the call is a content reject naming the file."""
        with pytest.raises(dagster.Failure, match=name) as raised:
            call()
        assert not raised.value.allow_retries

    def test_a_zip_that_is_no_workbook_package(
        self, tmp_path: pathlib.Path
    ) -> None:
        """openpyxl raises KeyError for a missing [Content_Types].xml."""
        path = tmp_path / "r.xlsx"
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("notes.txt", "hello")
        self._refused(
            lambda: _parsing.read_rows(path, path.name, _helpers.feed()),
            "r.xlsx",
        )

    def test_a_zip_with_no_workbook_part(self, tmp_path: pathlib.Path) -> None:
        """openpyxl raises a bare OSError when no part is a workbook."""
        path = tmp_path / "r.xlsx"
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr(
                "[Content_Types].xml",
                '<Types xmlns="http://schemas.openxmlformats.org/package/2006/'
                'content-types"><Default Extension="xml" '
                'ContentType="application/xml"/></Types>',
            )
        self._refused(
            lambda: _parsing.read_rows(path, path.name, _helpers.feed()),
            "r.xlsx",
        )

    def test_a_filesystem_error_is_retried(
        self, tmp_path: pathlib.Path
    ) -> None:
        """An OSError with an errno is the disk's, not the vendor's."""
        path = tmp_path / "r.xlsx"
        path.write_bytes(b"PK\x03\x04")
        with (
            mock.patch.object(
                _parsing.pd, "ExcelFile", side_effect=OSError(5, "I/O error")
            ),
            pytest.raises(OSError, match="I/O error"),
        ):
            _parsing.read_rows(path, path.name, _helpers.feed())

    def test_a_truncated_workbook(self, tmp_path: pathlib.Path) -> None:
        """A download cut short leaves a zip with no central directory."""
        content = _parsing_helpers.workbook_bytes(
            [[f"P{index}", index] for index in range(500)]
        )
        path = _parsing_helpers.write(
            tmp_path, "r.xlsx", content[: len(content) // 2]
        )
        self._refused(
            lambda: _parsing.read_rows(path, path.name, _helpers.feed()),
            "r.xlsx",
        )

    def test_a_damaged_lzma_worksheet(self, tmp_path: pathlib.Path) -> None:
        """A workbook part may be LZMA. A damaged one raises LZMAError."""
        content = _parsing_helpers.workbook_bytes(
            [[f"P{index}", index] for index in range(3000)]
        )
        path = tmp_path / "r.xlsx"
        with (
            zipfile.ZipFile(io.BytesIO(content)) as source,
            zipfile.ZipFile(path, "w") as archive,
        ):
            for info in source.infolist():
                archive.writestr(
                    info.filename,
                    source.read(info.filename),
                    compress_type=(
                        zipfile.ZIP_LZMA
                        if "worksheets/" in info.filename
                        else zipfile.ZIP_DEFLATED
                    ),
                )
        with zipfile.ZipFile(path) as archive:
            sheet = archive.getinfo("xl/worksheets/sheet1.xml")
        damaged = bytearray(path.read_bytes())
        start = (
            sheet.header_offset + 30 + len(sheet.filename) + len(sheet.extra)
        )
        for index in range(start + 20, start + 60):
            damaged[index] ^= 0x5A
        path.write_bytes(bytes(damaged))
        self._refused(
            lambda: _parsing.read_rows(path, path.name, _helpers.feed()),
            "r.xlsx",
        )

    def test_a_workbook_with_no_sheet(self, tmp_path: pathlib.Path) -> None:
        """A workbook that lists no sheet is refused, not an IndexError."""
        path = tmp_path / "r.xlsx"
        path.write_bytes(b"PK\x03\x04")
        book = mock.MagicMock()
        book.__enter__.return_value.sheet_names = []
        with mock.patch.object(_parsing.pd, "ExcelFile", return_value=book):
            self._refused(
                lambda: _parsing.read_rows(path, path.name, _helpers.feed()),
                "r.xlsx",
            )

    def test_a_workbook_with_a_truncated_sheet(
        self, tmp_path: pathlib.Path
    ) -> None:
        """openpyxl's XML parser raises ParseError for a sheet whose XML is
        cut short inside an intact zip."""
        path = tmp_path / "r.xlsx"
        path.write_bytes(_parsing_helpers.truncated_sheet_xlsx())
        self._refused(
            lambda: _parsing.read_rows(path, path.name, _helpers.feed()),
            "r.xlsx",
        )

    def test_a_damaged_biff_workbook(self, tmp_path: pathlib.Path) -> None:
        """xlrd raises CompDocError for a broken OLE2 container."""
        path = _parsing_helpers.write(
            tmp_path,
            "r.xls",
            b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\0" * 600,
        )
        self._refused(
            lambda: _parsing.read_rows(
                path, path.name, _helpers.feed(file_format="xls")
            ),
            "r.xls",
        )

    def test_a_quoted_field_past_the_csv_field_limit(
        self, tmp_path: pathlib.Path
    ) -> None:
        """An unbalanced quote runs one field to the end of the file,
        which the csv module refuses past its field limit."""
        path = _parsing_helpers.write(
            tmp_path,
            "r.csv",
            b'Pick Slip\nA\n"' + b"x" * 300_000 + b"\nB\n",
        )
        self._refused(
            lambda: _parsing.read_rows(
                path, path.name, _parsing_helpers.CSV_FEED
            ),
            "r.csv",
        )

    def test_an_unbalanced_quote_at_the_end_of_a_csv(
        self, tmp_path: pathlib.Path
    ) -> None:
        """pandas raises ParserError for a quote never closed."""
        path = _parsing_helpers.write(
            tmp_path, "r.csv", b'Pick Slip,Units\n"A,1\n'
        )
        self._refused(
            lambda: _parsing.read_rows(
                path, path.name, _parsing_helpers.CSV_FEED
            ),
            "r.csv",
        )


class TestOwnFaults:
    """Tests that an error raised by this module's own code is an error,
    retried and investigated, never recorded as the vendor's bad data."""

    def test_a_key_error_mapping_a_csv_header_propagates(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The catch is for the readers' refusals, not for ours."""
        path = _parsing_helpers.write(
            tmp_path, "r.csv", b"Pick Slip,Units\nA,1\n"
        )
        with (
            mock.patch.object(
                _parsing._feeds, "header_key", side_effect=KeyError("bug")
            ),
            pytest.raises(KeyError, match="bug"),
        ):
            _parsing.read_rows(path, path.name, _parsing_helpers.CSV_FEED)


class TestRefusalsNameTheDeliveredFile:
    """Tests that a refusal names the file the vendor sent, never the
    scratch name it was downloaded to, so an operator can find it."""

    _SENT: Final = "Pick Slip_20261007.csv"

    def _refused(self, call: Callable[[], object], sent: str) -> str:
        """The refusal's message, asserted to name `sent` and not the
        scratch file."""
        with pytest.raises(dagster.Failure) as raised:
            call()
        message = str(raised.value.description)
        assert repr(sent) in message
        assert "'attachment'" not in message
        return message

    @pytest.mark.parametrize(
        ("content", "feed", "expected"),
        [
            (b"<html></html>", _parsing_helpers.CSV_FEED, "HTML or XML"),
            (b"PK\x03\x04", _parsing_helpers.CSV_FEED, "declared csv"),
            (b"", _parsing_helpers.CSV_FEED, "is empty"),
            (b"", _helpers.feed(), "is empty"),
            (b"\xef\xbb\xbf \r\n", _helpers.feed(), "is empty"),
            (
                b'Pick Slip,Units\n"A,1\n',
                _parsing_helpers.CSV_FEED,
                "as a CSV",
            ),
            (b"PK\x03\x04broken", _helpers.feed(), "as a workbook"),
        ],
    )
    def test_a_refused_attachment(
        self,
        tmp_path: pathlib.Path,
        content: bytes,
        feed: _feeds.Feed,
        expected: str,
    ) -> None:
        """Each refusal of a read names the attachment."""
        path = _parsing_helpers.write(tmp_path, "attachment", content)
        message = self._refused(
            lambda: _parsing.parse_file(
                path, self._SENT, feed, _parsing_helpers.LOGGER
            ),
            self._SENT,
        )
        assert expected in message


class TestDuplicateHeaders:
    """Tests that a header sent twice fails the delivery, as two headers
    reducing to one key do, rather than pandas renaming the second."""

    def test_a_csv_header_sent_twice(self, tmp_path: pathlib.Path) -> None:
        """pandas would read `Pick Slip.1`, which no column takes, and
        drop its values silently."""
        path = _parsing_helpers.write(
            tmp_path, "r.csv", b"Pick Slip,Units,Pick Slip\nA,1,B\n"
        )
        with pytest.raises(dagster.Failure, match="both reduce") as raised:
            _parsing.parse_file(
                path,
                "r.csv",
                _parsing_helpers.CSV_FEED,
                _parsing_helpers.LOGGER,
            )
        assert not raised.value.allow_retries
        assert "'Pick Slip' and 'Pick Slip'" in str(raised.value.description)

    def test_a_workbook_header_sent_twice(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The same for a sheet, below a title row."""
        path = _parsing_helpers.workbook(
            tmp_path,
            "Data",
            [["Report"], ["Units", "Pick Slip", "Units"], [1, "A", 2]],
        )
        feed = _helpers.feed(header_row=1)
        with pytest.raises(dagster.Failure, match="'Units' and 'Units'"):
            _parsing.parse_file(path, "r.xlsx", feed, _parsing_helpers.LOGGER)

    def test_blank_headers_are_not_duplicates(
        self, tmp_path: pathlib.Path
    ) -> None:
        """pandas names each `Unnamed: n`, which is decoration."""
        path = _parsing_helpers.write(tmp_path, "r.csv", b"Pick Slip,,\nA,,\n")
        parsed = _parsing.parse_file(
            path, "r.csv", _parsing_helpers.CSV_FEED, _parsing_helpers.LOGGER
        )
        assert parsed.frame["pickslip"].tolist() == ["A"]
        book = _parsing_helpers.workbook(
            tmp_path, "Data", [["Pickslip", None, None, "Units"], ["A", 1]]
        )
        parsed = _parsing.parse_file(
            book, "r.xlsx", _helpers.feed(), _parsing_helpers.LOGGER
        )
        assert parsed.frame["pickslip"].tolist() == ["A"]
