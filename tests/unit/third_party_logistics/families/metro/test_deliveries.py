"""In this module are tests for finding the Metro deliveries."""

import datetime
import pathlib
import stat
import time
from typing import Final, Union
from unittest import mock

import pytest

from sharkninja.common import sftp
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    deliveries,
)

_D2C: Final = metro_constants.D2C_CYCLECOUNT_CONFIG
_RTL: Final = metro_constants.RTL_CYCLECOUNT_CONFIG
_INVENTORY: Final = metro_constants.INVENTORY_CONFIG
_INBOX: Final = pathlib.Path(_RTL.remote_directory)
_ARCHIVE: Final = pathlib.Path(_RTL.archive_directory)
_B5: Final = "CYCLE COUNT METRO AND HYMUS (RETAIL)- 06-12-2026  B#5.csv"
_B6: Final = "CYCLE COUNT METRO AND HYMUS (RETAIL)- 06-12-2026 B#6.csv"
_JUNE_12: Final = datetime.date(2026, 6, 12)


def _archived(file_name: str, collected: str = "20260615074009") -> str:
    """A name as the archive holds it."""
    return file_name.replace(".csv", f"-{collected}.csv")


def _entry(
    filename: str,
    age: float = 3600,
    st_mode: Union[int, None] = stat.S_IFREG,
    size: int = 100,
) -> mock.Mock:
    """A stand-in for one entry of a Paramiko listing."""
    return mock.Mock(
        filename=filename,
        st_mtime=int(time.time() - age),
        st_mode=st_mode,
        st_size=size,
    )


def _by_date(
    config: metro_constants.MetroReportConfig,
    inbox: list[str],
    archive: list[str],
    logger: Union[mock.Mock, None] = None,
) -> dict[datetime.date, list[deliveries.Delivery]]:
    """`by_date` over an inbox and an archive listing."""
    return deliveries.by_date(
        logger or mock.Mock(),
        config,
        {
            pathlib.Path(config.archive_directory): [
                mock.Mock(filename=name, st_size=None, st_mtime=None)
                for name in archive
            ],
            pathlib.Path(config.remote_directory): [
                mock.Mock(filename=name, st_size=None, st_mtime=None)
                for name in inbox
            ],
        },
    )


def _session(listings: dict[pathlib.Path, list[mock.Mock]]) -> mock.Mock:
    """A resource whose one client lists `listings` by directory."""
    client = mock.Mock()
    cwd: list[str] = []
    client.chdir.side_effect = cwd.append
    client.listdir_attr.side_effect = lambda: listings[pathlib.Path(cwd[-1])]
    resource = mock.Mock()
    resource.get_client.return_value = client
    return resource


@pytest.mark.parametrize(
    ("config", "file_name", "expected"),
    [
        (_D2C, "CYCLE COUNT D2C- 01-30-2025  #44.csv", (2025, 1, 30)),
        (_RTL, _B5, (2026, 6, 12)),
        (
            _INVENTORY,
            "Metro_SharkNinja_Inventory_2026-07-01.csv",
            (2026, 7, 1),
        ),
        # Case never decides whether a file is loaded.
        (_D2C, "cycle count d2c- 01-30-2025.CSV", (2025, 1, 30)),
        (_RTL, "Cycle Count Metro (Retail)- 06-12-2026.csv", (2026, 6, 12)),
    ],
)
def test_the_date_comes_from_the_file_name(
    config: metro_constants.MetroReportConfig,
    file_name: str,
    expected: tuple[int, int, int],
) -> None:
    """A file is named for its date and lands the next day."""
    assert deliveries.delivery_date(config, file_name) == datetime.date(
        *expected
    )


@pytest.mark.parametrize(
    "file_name",
    [
        # Two digit years.
        "CYCLE COUNT D2C- 01-09-25  JANUARY  COUNTS  #8.csv",
        "BadYear_CYCLE COUNT D2C- 09-23-24.csv",
        "NoCentury_CYCLE COUNT D2C- 10-16-24.csv",
        "CYCLE COUNT D2C- 13-45-2025.csv",
        "CYCLE COUNT METRO AND PBR (RETAIL)- 01-06-2025.csv",
        # Rejected by the warehouse, though its date is valid.
        "Bad_CYCLE COUNT D2C- 01-06-2025.csv",
    ],
)
def test_a_name_without_a_usable_date_is_skipped(file_name: str) -> None:
    """Tests a malformed, rejected or foreign name yields `None`."""
    assert deliveries.delivery_date(_D2C, file_name) is None


@pytest.mark.parametrize(
    "archived",
    [_archived(_B5), _archived(_B5).replace(".csv", ".CSV")],
)
def test_the_archive_suffix_is_removed(archived: str) -> None:
    """Tests only the collection time is stripped, whatever the case."""
    assert deliveries.delivered_name(archived).lower() == _B5.lower()
    assert deliveries.delivered_name(_B5) == _B5


def test_every_file_of_a_date_is_found_across_inbox_and_archive() -> None:
    """Several batches of one date are all loaded."""
    found = _by_date(_RTL, inbox=[_B6], archive=[_archived(_B5)])[_JUNE_12]

    assert [(d.file_name, d.remote_path) for d in found] == [
        (_B5, _ARCHIVE / _archived(_B5)),
        (_B6, _INBOX / _B6),
    ]


def test_a_file_archived_twice_is_taken_once_from_its_latest_copy() -> None:
    """Loading both copies would double the file's rows."""
    later = _archived(_B5, "20260618075836")

    found = _by_date(_RTL, inbox=[], archive=[later, _archived(_B5)])

    assert [d.remote_path for d in found[_JUNE_12]] == [_ARCHIVE / later]


def test_the_inbox_copy_wins_over_the_archived_one() -> None:
    """Tests a file still in the inbox is read from there."""
    found = _by_date(_RTL, inbox=[_B5], archive=[_archived(_B5)])

    assert [d.remote_path for d in found[_JUNE_12]] == [_INBOX / _B5]


def test_copies_differing_only_in_case_are_one_file() -> None:
    """Matching ignores case, so deduplication must too."""
    archived = _archived(_B5).upper()

    found = _by_date(_RTL, inbox=[_B5], archive=[archived])[_JUNE_12]

    assert [(d.file_name, d.remote_path) for d in found] == [
        (_B5, _INBOX / _B5)
    ]


def test_the_latest_collection_wins_whatever_the_case_of_each_copy() -> None:
    """Tests the archive suffix, not the name's case, picks the copy."""
    earlier = _archived(_B5, "20260615074009").lower()
    later = _archived(_B5, "20260618075836").upper()

    for archive in ([earlier, later], [later, earlier]):
        found = _by_date(_RTL, inbox=[], archive=archive)[_JUNE_12]
        assert [d.remote_path for d in found] == [_ARCHIVE / later]


def test_the_shared_inbox_is_split_by_report() -> None:
    """D2C and retail cycle counts land in one directory."""
    d2c = "CYCLE COUNT D2C- 06-12-2026  #3.csv"

    for config, expected in ((_D2C, d2c), (_RTL, _B5)):
        found = _by_date(config, inbox=[_B5, d2c], archive=[])[_JUNE_12]
        assert [delivery.file_name for delivery in found] == [expected]


def test_an_unloadable_file_is_left_out_with_a_warning() -> None:
    """Rejected, undated and misfiled files are excluded, but visibly."""
    logger = mock.Mock()
    ignored = [
        "Bad_" + _B6,
        "BadYear_CYCLE COUNT METRO AND PBR (RETAIL)- 09-23-24.csv",
        # A D2C file misfiled in the retail archive.
        "CYCLE COUNT D2C- 06-30-2021.csv",
    ]

    by_date = _by_date(_RTL, inbox=[], archive=[*ignored, _B5], logger=logger)

    assert list(by_date) == [_JUNE_12]
    logger.warning.assert_called_once()
    assert all(name in logger.warning.call_args.args[0] for name in ignored)


def test_an_inbox_file_no_report_recognizes_is_warned_of() -> None:
    """Neither cycle count loads it, so both say so."""
    unknown = "CYCLE COUNT METRO (WHOLESALE)- 06-12-2026.csv"

    for config in (_D2C, _RTL):
        logger = mock.Mock()
        _by_date(config, inbox=[unknown], archive=[], logger=logger)
        assert unknown in logger.warning.call_args.args[0]


def test_the_sibling_reports_files_are_not_warned_of() -> None:
    """A D2C file in `/metro/CycleCount` is expected, not ignored."""
    logger = mock.Mock()

    _by_date(
        _RTL,
        inbox=["CYCLE COUNT D2C- 06-12-2026  #3.csv", _B5],
        archive=[],
        logger=logger,
    )

    logger.warning.assert_not_called()


def test_listing_and_download_share_one_connection() -> None:
    """A connection per directory costs an SSH handshake each."""
    resource = _session(
        {
            _ARCHIVE: [_entry(_archived(_B5), size=7)],
            _INBOX: [
                _entry(_B6),
                # Still being written: present, but not settled.
                _entry(_B6.replace("B#6", "B#7"), age=10),
                _entry("Archive", st_mode=stat.S_IFDIR),
                _entry(_B6.replace(".csv", ".txt")),
                _entry(sftp.EXCEL_LOCK_FILE_PREFIX + _B6),
            ],
        }
    )

    with deliveries.one_connection(mock.Mock(), resource) as session:
        listing = deliveries.list_deliveries(mock.Mock(), _RTL, session)
        session.get_client().get("a", "b")

    client = resource.get_client.return_value
    assert resource.get_client.call_count == 1
    client.close.assert_called_once()
    client.get.assert_called_once_with("a", "b")
    assert [(d.file_name, d.size) for d in listing.by_date[_JUNE_12]] == [
        (_B5, 7),
        (_B6, 100),
    ]
    assert _B6.replace("B#6", "B#7").casefold() in listing.present
    assert (
        sftp.EXCEL_LOCK_FILE_PREFIX + _B6
    ).casefold() not in listing.present


def test_a_missing_directory_lists_as_empty() -> None:
    """Tests a directory that does not exist does not fail the listing."""
    resource = mock.Mock()
    resource.get_client.return_value.chdir.side_effect = FileNotFoundError

    with deliveries.one_connection(mock.Mock(), resource) as session:
        listing = deliveries.list_deliveries(mock.Mock(), _RTL, session)

    assert not listing.by_date
    assert not listing.present
