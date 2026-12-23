"""In this module are tests for finding a Motivational delivery."""

import datetime
import pathlib
from typing import Final, Union
from unittest import mock

import pytest

from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)
from sharkninja.third_party_logistics.families.motivational import (
    deliveries,
)

_CYCLECOUNT: Final = motivational_constants.CYCLECOUNT_CONFIG
_INVENTORY: Final = motivational_constants.INVENTORY_CONFIG
_CYCLECOUNT_FILE: Final = "142_cycle_counts_20260909_1109.csv"
_LIST: Final = "list_attr_tolerating_missing_directory"


def _attributes(filename: str, st_mtime: Union[int, None] = 1) -> mock.Mock:
    """A stand-in for one entry of an SFTP listing."""
    return mock.Mock(filename=filename, st_mtime=st_mtime)


def _names(listing: list[mock.Mock]) -> list[str]:
    """The names picked out of a listing for 142 on 2026-09-09."""
    with mock.patch.object(deliveries.sftp, _LIST, return_value=listing):
        return deliveries.matching_file_names(
            mock.Mock(),
            _CYCLECOUNT,
            mock.Mock(),
            deliveries.DeliveryKey("142", datetime.date(2026, 9, 9)),
            pathlib.Path(_CYCLECOUNT.remote_directory),
        )


@pytest.mark.parametrize(
    ("config", "file_name"),
    [
        (_CYCLECOUNT, _CYCLECOUNT_FILE),
        (_INVENTORY, "142-ClientInventory-20260909.csv"),
        # An archived name carries its collection time after the date.
        (_CYCLECOUNT, "142_cycle_counts_20260909-20260911073003.csv"),
    ],
)
def test_the_delivery_date_comes_from_the_file_name(
    config: motivational_constants.MotivationalReportConfig, file_name: str
) -> None:
    """A file is named for its date and lands the next day."""
    assert deliveries.delivery_date(
        file_name, config.date_pattern
    ) == datetime.date(2026, 9, 9)


@pytest.mark.parametrize(
    "file_name",
    [
        "142_cycle_counts_20260931_1109.csv",
        "142_cycle_counts_20261301_1109.csv",
    ],
)
def test_an_impossible_date_in_a_name_is_skipped(file_name: str) -> None:
    """Tests a malformed date yields `None` rather than raising."""
    assert (
        deliveries.delivery_date(file_name, _CYCLECOUNT.date_pattern) is None
    )


def test_only_the_partitions_own_date_is_matched() -> None:
    """Tests other dates in the directory are ignored."""
    listing = [
        _attributes("142_cycle_counts_20260908_1109.csv"),
        _attributes(_CYCLECOUNT_FILE),
        _attributes("142_cycle_counts_20260910_1109.csv"),
    ]

    assert _names(listing) == [_CYCLECOUNT_FILE]


def test_the_newest_delivery_is_last() -> None:
    """A resend is ordered by mtime, and a missing mtime sorts oldest."""
    resent = "142_cycle_counts_20260909_0800.csv"
    listing = [
        _attributes(resent, st_mtime=200),
        _attributes(_CYCLECOUNT_FILE, st_mtime=100),
        _attributes("142_cycle_counts_20260909_0700.csv", st_mtime=None),
    ]

    assert _names(listing)[-1] == resent


def test_a_merchant_with_an_archive_searches_the_inbox_then_the_archive() -> (
    None
):
    """Cycle count files are moved to an archive per channel."""
    for merchant_id, channel in (("735", "D2C"), ("2502", "RTL")):
        assert deliveries.searched_directories(_CYCLECOUNT, merchant_id) == (
            pathlib.Path("/motivational/CycleCount"),
            pathlib.Path(
                f"/archive/Motivational_Archive/{channel}/CycleCount"
            ),
        )


def test_inventory_searches_the_inbox_only() -> None:
    """Nothing moves the inventory `.csv`."""
    for merchant_id in _INVENTORY.merchants.accepted:
        assert deliveries.searched_directories(_INVENTORY, merchant_id) == (
            pathlib.Path("/motivational/Inventory"),
        )


def test_delivered_dates_include_the_archive() -> None:
    """A date only in the archive is still found."""
    listings = {
        pathlib.Path("/motivational/CycleCount"): [],
        pathlib.Path("/archive/Motivational_Archive/D2C/CycleCount"): [
            _attributes("735_cycle_counts_20260918-20260921073003.csv")
        ],
    }

    with mock.patch.object(
        deliveries.sftp,
        _LIST,
        side_effect=lambda _l, _r, directory, **_k: listings[directory],
    ):
        dates = deliveries.delivered_dates(
            mock.Mock(), _CYCLECOUNT, mock.Mock(), "735"
        )

    assert dates == {datetime.date(2026, 9, 18)}


@pytest.mark.parametrize(
    ("file_name", "expected"),
    [
        ("4019_cycle_counts_20260909_1109.csv", ["4019"]),
        # Excluded on purpose, so not reported.
        (_CYCLECOUNT_FILE, []),
        # A rejected file is not a merchant called `Bad`.
        ("Bad_142_cycle_counts_20231110_1111.csv", []),
    ],
)
def test_only_an_undeclared_merchant_is_reported(
    file_name: str, expected: list[str]
) -> None:
    """Tests which merchants are reported as undeclared."""
    logger = mock.Mock()
    with mock.patch.object(
        deliveries.sftp, _LIST, return_value=[_attributes(file_name)]
    ):
        undeclared = deliveries.undeclared_merchant_ids(
            logger, _CYCLECOUNT, mock.Mock()
        )

    assert undeclared == expected
    assert logger.warning.called == bool(expected)


@pytest.mark.parametrize(
    ("file_name", "expected"),
    [
        (
            "735_cycle_counts_20260925-20260928073004.csv",
            "735_cycle_counts_20260925.csv",
        ),
        (
            "735_cycle_counts_20260929_1109-20260930073004.csv",
            "735_cycle_counts_20260929_1109.csv",
        ),
        ("735_cycle_counts_20260929.csv", "735_cycle_counts_20260929.csv"),
        (
            "142-ClientInventory-20260909.csv",
            "142-ClientInventory-20260909.csv",
        ),
    ],
)
def test_the_delivered_name_drops_the_archive_suffix(
    file_name: str, expected: str
) -> None:
    """Tests a delivery keeps one name whether read from the inbox or the
    archive."""
    assert deliveries.delivered_name(file_name) == expected
