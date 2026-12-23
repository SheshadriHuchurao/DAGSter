"""Tests opening zip deliveries in the run, never in the sensor."""

import io
import pathlib
import zipfile
from collections.abc import Callable
from unittest import mock

import pytest

import dagster
from sharkninja.vendor_email import _constants, _parsing
from tests.unit.vendor_email import _parsing_helpers


class TestMembers:
    """Tests choosing and unpacking a zip's members."""

    def test_parses_matching_members_and_skips_the_rest(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Same-named members in two folders are both kept. Nothing is left
        on disk once they are parsed."""
        path = _zip(
            tmp_path,
            {
                "a/report_1.csv": b"Pick Slip\nA\n",
                "b/report_1.csv": b"Pick Slip\nB\n",
                "readme.txt": b"hello",
            },
        )
        parsed = _parsing.parse_delivery(
            path,
            "pick slips_1.zip",
            _parsing_helpers.ZIP_FEED,
            tmp_path / "w",
            _parsing_helpers.LOGGER,
        )
        assert [p.file_name for p in parsed] == ["report_1.csv"] * 2
        assert [p.frame["pickslip"].tolist() for p in parsed] == [["A"], ["B"]]
        assert not (tmp_path / "w").exists()

    def test_a_skipped_member_is_logged_with_the_attachments_name(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The skip names the attachment, too."""
        path = _zip(
            tmp_path,
            {"report_1.csv": b"Pick Slip\nA\n", "readme.txt": b"hello"},
        )
        logger = mock.MagicMock()
        _parsing.parse_delivery(
            path,
            "pick slips_1.zip",
            _parsing_helpers.ZIP_FEED,
            tmp_path / "w",
            logger,
        )
        (skipped,) = (
            call
            for call in logger.info.call_args_list
            if call.args[0].startswith("Skipping")
        )
        assert "pick slips_1.zip" in skipped.args

    def test_members_within_the_archive_cap_unpack(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The total cap is on the sum, not on each member."""
        monkeypatch.setattr(_constants, "MAX_ARCHIVE_BYTES", 100)
        path = _zip(
            tmp_path, {"report_1.csv": b"x" * 50, "report_2.csv": b"y" * 50}
        )
        assert len(_extract(path, tmp_path)) == 2


class TestRefusals:
    """Tests that a bad archive refuses its delivery for good."""

    @pytest.mark.parametrize(
        ("members", "expected"),
        [
            ({"inner.zip": b"PK"}, "nested archive"),
            ({"other.csv": b"a\n"}, "No member"),
        ],
    )
    def test_a_refused_archive(
        self,
        tmp_path: pathlib.Path,
        members: dict[str, bytes],
        expected: str,
    ) -> None:
        """An archive-level refusal names the attachment."""
        path = _zip(tmp_path, members)
        message = _refused(
            lambda: _parsing.parse_delivery(
                path,
                "pick slips_1.zip",
                _parsing_helpers.ZIP_FEED,
                tmp_path / "w",
                _parsing_helpers.LOGGER,
            ),
            "pick slips_1.zip",
        )
        assert expected in message

    def test_a_refused_member_names_the_member_and_the_attachment(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A member is found by both names."""
        path = _zip(tmp_path, {"report_1.csv": b""})
        message = _refused(
            lambda: _parsing.parse_delivery(
                path,
                "pick slips_1.zip",
                _parsing_helpers.ZIP_FEED,
                tmp_path / "w",
                _parsing_helpers.LOGGER,
            ),
            "pick slips_1.zip",
        )
        assert "report_1.csv" in message

    def test_a_part_extracted_refusal_leaves_no_member(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The first member is on disk when the second passes the cap."""
        monkeypatch.setattr(_constants, "MAX_MEMBER_BYTES", 60)
        monkeypatch.setattr(_constants, "MAX_ARCHIVE_BYTES", 100)
        path = _zip(
            tmp_path, {"report_1.csv": b"x" * 50, "report_2.csv": b"y" * 51}
        )
        with pytest.raises(dagster.Failure):
            _parse(path, tmp_path)
        assert not (tmp_path / "w").exists()

    def test_a_member_refused_early_leaves_no_member_on_disk(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The first member is empty, so the second is never parsed. Every
        member is extracted first, so the refusal removes both."""
        path = _zip(
            tmp_path,
            {"report_1.csv": b"", "report_2.csv": b"Pick Slip,Units\nA,1\n"},
        )
        with pytest.raises(dagster.Failure):
            _parse(path, tmp_path)
        assert not (tmp_path / "w").exists()

    def test_bytes_that_are_no_zip(self, tmp_path: pathlib.Path) -> None:
        """A zip signature followed by garbage is unreadable."""
        path = _parsing_helpers.write(
            tmp_path, "attachment", b"PK\x03\x04broken"
        )
        _refused(lambda: _extract(path, tmp_path), "pick slips_1.zip")

    def test_an_encrypted_member(self, tmp_path: pathlib.Path) -> None:
        """zipfile raises RuntimeError for a member needing a password."""
        content = _zip_bytes()
        content[6] |= 1
        content[content.find(b"PK\x01\x02") + 8] |= 1
        path = _parsing_helpers.write(tmp_path, "attachment", bytes(content))
        _refused(lambda: _extract(path, tmp_path), "pick slips_1.zip")

    def test_a_compression_method_zipfile_lacks(
        self, tmp_path: pathlib.Path
    ) -> None:
        """zipfile raises NotImplementedError for an unknown method."""
        content = _zip_bytes()
        content[8] = 99
        content[content.find(b"PK\x01\x02") + 10] = 99
        path = _parsing_helpers.write(tmp_path, "attachment", bytes(content))
        _refused(lambda: _extract(path, tmp_path), "pick slips_1.zip")

    def test_a_corrupt_deflated_member(self, tmp_path: pathlib.Path) -> None:
        """zlib raises its own error for a damaged deflate stream."""
        content = _zip_bytes(zipfile.ZIP_DEFLATED)
        for index in range(50, 90):
            content[index] ^= 0x5A
        path = _parsing_helpers.write(tmp_path, "attachment", bytes(content))
        _refused(lambda: _extract(path, tmp_path), "pick slips_1.zip")

    def test_a_bzip2_member_is_refused_before_it_unpacks(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A damaged bzip2 stream raises a bare OSError mid-read."""
        content = _zip_bytes(zipfile.ZIP_BZIP2)
        for index in range(50, 90):
            content[index] ^= 0x5A
        path = _parsing_helpers.write(tmp_path, "attachment", bytes(content))
        message = _refused(lambda: _parse(path, tmp_path), "pick slips_1.zip")
        assert "compression method 12" in message

    def test_an_lzma_member_is_refused_before_it_unpacks(
        self, tmp_path: pathlib.Path
    ) -> None:
        """LZMA can buffer far past a read's size before the caps count it."""
        path = _parsing_helpers.write(
            tmp_path, "attachment", bytes(_zip_bytes(zipfile.ZIP_LZMA))
        )
        message = _refused(lambda: _parse(path, tmp_path), "pick slips_1.zip")
        assert "compression method 14" in message

    def test_a_member_unpacking_past_the_cap(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The cap counts bytes written, not what the zip claims."""
        monkeypatch.setattr(_constants, "MAX_MEMBER_BYTES", 10)
        path = _zip(tmp_path, {"report_1.csv": b"x" * 100})
        with pytest.raises(dagster.Failure, match="unpacks past") as raised:
            _extract(path, tmp_path)
        assert "'pick slips_1.zip'" in str(raised.value.description)

    def test_members_unpacking_past_the_archive_cap(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Fifty members each under their own cap can still fill a disk."""
        monkeypatch.setattr(_constants, "MAX_MEMBER_BYTES", 60)
        monkeypatch.setattr(_constants, "MAX_ARCHIVE_BYTES", 100)
        path = _zip(
            tmp_path, {"report_1.csv": b"x" * 50, "report_2.csv": b"y" * 51}
        )
        with pytest.raises(dagster.Failure, match="in all") as raised:
            _extract(path, tmp_path)
        assert "'pick slips_1.zip'" in str(raised.value.description)

    def test_too_many_members(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A zip of thousands of members is not a report."""
        monkeypatch.setattr(_constants, "MAX_ARCHIVE_MEMBERS", 1)
        path = _zip(tmp_path, {"report_1.csv": b"a", "report_2.csv": b"b"})
        with pytest.raises(dagster.Failure, match="members"):
            _extract(path, tmp_path)

    def test_a_value_error_choosing_a_member_propagates(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Matching a member's name is this module's own code, so its error
        is a bug, not a refusal."""
        path = _zip(tmp_path, {"report_1.csv": b"Pick Slip\nA\n"})
        with (
            mock.patch.object(
                _parsing.fnmatch, "fnmatchcase", side_effect=ValueError("bug")
            ),
            pytest.raises(ValueError, match="bug"),
        ):
            _extract(path, tmp_path)


def _zip(tmp_path: pathlib.Path, members: dict[str, bytes]) -> pathlib.Path:
    """A zip holding these members, stored under a scratch name."""
    path = tmp_path / "attachment"
    with zipfile.ZipFile(path, "w") as archive:
        for name, content in members.items():
            archive.writestr(name, content)
    return path


def _extract(path: pathlib.Path, tmp_path: pathlib.Path) -> list[object]:
    """The members the zip feed extracts from `path`."""
    return list(
        _parsing.extract_members(
            path,
            "pick slips_1.zip",
            _parsing_helpers.ZIP_FEED,
            tmp_path / "w",
            _parsing_helpers.LOGGER,
        )
    )


def _parse(path: pathlib.Path, tmp_path: pathlib.Path) -> list[object]:
    """The zip feed's parsed members of `path`."""
    return list(
        _parsing.parse_delivery(
            path,
            "pick slips_1.zip",
            _parsing_helpers.ZIP_FEED,
            tmp_path / "w",
            _parsing_helpers.LOGGER,
        )
    )


def _refused(call: Callable[[], object], name: str) -> str:
    """The refusal's message, asserted to be for good and to name the
    attachment, not the scratch file."""
    with pytest.raises(dagster.Failure) as raised:
        call()
    assert not raised.value.allow_retries
    message = str(raised.value.description)
    assert repr(name) in message
    assert "'attachment'" not in message
    return message


def _zip_bytes(compression: int = zipfile.ZIP_STORED) -> bytearray:
    """A zip of one matching member, as bytes to corrupt."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=compression) as archive:
        archive.writestr(
            "report_1.csv",
            "Pick Slip\n" + "".join(f"P{i * 7919}\n" for i in range(5000)),
        )
    return bytearray(buffer.getvalue())
