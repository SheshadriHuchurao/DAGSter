"""In this module are tests for finding a Universal delivery."""

import datetime
import pathlib
from typing import Final
from unittest import mock

from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)
from sharkninja.third_party_logistics.families.universal import (
    deliveries,
)

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_CYCLECOUNT: Final = universal_constants.CYCLECOUNT_CONFIG
_INBOX: Final = pathlib.Path("/Universal/CycleCount")
_ARCHIVE: Final = pathlib.Path("/archive/Universal_Archive/CycleCount")
_MORNING: Final = "SN Cycle counts 08.31.2026-08.31.2026-14-44.csv"
_EVENING: Final = "SN Cycle counts 08.31.2026-08.31.2026-18-30.csv"
_LIST: Final = "list_attr_tolerating_missing_directory"


def _attributes(filename: str, st_size: int = 100) -> mock.Mock:
    """A stand-in for one entry of an SFTP listing."""
    return mock.Mock(filename=filename, st_size=st_size, st_mtime=1)


def _by_date(
    listings: dict[pathlib.Path, list[mock.Mock]],
) -> dict[datetime.date, list[deliveries.Delivery]]:
    """What `deliveries_by_date` makes of these listings from 2026-08-01."""
    with mock.patch.object(
        deliveries.sftp,
        _LIST,
        side_effect=lambda _l, _r, directory, **_k: listings.get(
            directory, []
        ),
    ):
        return deliveries.deliveries_by_date(
            mock.Mock(), _CYCLECOUNT, mock.Mock(), datetime.date(2026, 8, 1)
        )


def test_the_inbox_is_searched_before_the_archive() -> None:
    """A resend still in the inbox beats an older archived copy."""
    assert deliveries.searched_directories(_CYCLECOUNT) == (_INBOX, _ARCHIVE)


def test_every_file_of_a_date_is_found() -> None:
    """A second count later in the day loads too, as legacy loads both."""
    found = _by_date(
        {_ARCHIVE: [_attributes(_MORNING), _attributes(_EVENING)]}
    )

    assert [d.name for d in found[datetime.date(2026, 8, 31)]] == [
        _MORNING,
        _EVENING,
    ]


def test_a_name_in_both_directories_is_read_from_the_inbox() -> None:
    """The inbox copy is the one still current."""
    found = _by_date(
        {
            _INBOX: [_attributes(_MORNING, st_size=200)],
            _ARCHIVE: [_attributes(_MORNING, st_size=100)],
        }
    )

    (delivery,) = found[datetime.date(2026, 8, 31)]
    assert delivery.remote_path == _INBOX / _MORNING
    assert delivery.size == 200


def test_dates_before_the_earliest_are_left_out() -> None:
    """Years of archive must not become years of run requests."""
    found = _by_date(
        {
            _ARCHIVE: [
                _attributes("SN Cycle counts 05.13.2021-05.20.2021-1.csv")
            ]
        }
    )

    assert not found


def test_the_digest_changes_when_a_file_is_added_or_resent() -> None:
    """The fingerprint is what gives a changed date a run of its own."""
    morning = deliveries.Delivery(_MORNING, 100, 1, _ARCHIVE / _MORNING)
    evening = deliveries.Delivery(_EVENING, 50, 1, _ARCHIVE / _EVENING)
    resent = deliveries.Delivery(_MORNING, 120, 2, _INBOX / _MORNING)
    # A corrected resend can keep the name and the byte count.
    same_size = deliveries.Delivery(_MORNING, 100, 2, _INBOX / _MORNING)

    digest = deliveries.files_digest([morning])
    assert deliveries.files_digest([morning, evening]) != digest
    assert deliveries.files_digest([resent]) != digest
    assert deliveries.files_digest([same_size]) != digest
    assert deliveries.files_digest([evening, morning]) == (
        deliveries.files_digest([morning, evening])
    )


def test_each_report_has_its_own_not_found_hint() -> None:
    """Inventory's missing file must not blame cycle count's weekends."""
    for config in universal_constants.CONFIGS:
        assert config.identifier in deliveries._NOT_FOUND_HINTS
    assert (
        "weekend"
        not in deliveries._NOT_FOUND_HINTS[
            universal_constants.INVENTORY_CONFIG.identifier
        ]
    )


def test_an_inventory_resend_under_a_new_name_alone_is_loaded() -> None:
    """Tests an archived original and a renamed resend of one inventory date
    resolve to the resend, as its load replaces the whole date."""
    original = mock.Mock(
        filename="EPAutoReport_20260909030006.csv", st_size=1, st_mtime=1
    )
    resend = mock.Mock(
        filename="EPAutoReport_20260909091500.csv", st_size=1, st_mtime=2
    )
    listings = {
        pathlib.Path("/Universal"): [resend],
        pathlib.Path("/archive/Universal_Archive"): [original],
    }
    context = mock.Mock(partition_key="2026-09-09")

    with mock.patch.object(
        deliveries.sftp,
        _LIST,
        side_effect=lambda _l, _r, directory, **_k: listings.get(
            directory, []
        ),
    ):
        found = deliveries.find_delivered_files(
            context, universal_constants.INVENTORY_CONFIG, mock.Mock()
        )

    assert [delivery.remote_path for delivery in found] == [
        pathlib.Path("/Universal/EPAutoReport_20260909091500.csv")
    ]
    context.log.warning.assert_called_once()
