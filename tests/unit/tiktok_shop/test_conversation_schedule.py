"""The customer-service conversation list's schedule, across the fleet.

The list is capped at a fixed number of rows rather than dated, so how often
a storefront walks it decides whether conversations fall past the cap unseen.
These pin the cadence, the spacing in elapsed time and the fire times against
every other schedule. Cron and timezone are read from the same
``constants`` functions ``definitions`` registers them with; the registered
values are pinned against those in ``test_definitions_invariants``.
"""

from __future__ import annotations

import datetime
import zoneinfo

import pytest

from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop import definitions

# A repeat period must leave this share of itself as spare reach: the cap
# has to cover the period plus this fraction of it, so traffic one and a half
# times busier than the narrowest coverage seen still loses nothing.
_SAFETY_BUFFER = 0.5

# Three days around each clock change in America/New_York for 2026-27, so a
# gap stretched or shrunk by an hour falls inside a window.
_DST_WINDOWS = (
    datetime.date(2026, 10, 31),  # falls back on 1 Nov 2026
    datetime.date(2027, 3, 13),  # springs forward on 14 Mar 2027
)


def _cron_fires(cron: str) -> list[tuple[int, int]]:
    """Every (hour, minute) a daily cron fires at."""

    minute, hours, *_ = cron.split()
    return [(int(hour), int(minute)) for hour in hours.split(",")]


def _conversation_cron(shop_label: str) -> str:
    """The conversation cron ``definitions`` registers for one shop."""

    return definitions.constants.schedule_cron(shop_label, "conversations")


def _conversation_timezone(shop_label: str) -> str:
    """The timezone ``definitions`` reads that cron in."""

    return definitions.constants.schedule_timezone(
        shop_label, "conversations", definitions.EXECUTION_TIMEZONE
    )


def _instants(cron: str, timezone: str) -> list[list[datetime.datetime]]:
    """The UTC instants a cron fires at in a timezone, one list per window.

    Cron and timezone are read together, so the answer is elapsed time
    whatever timezone each schedule uses.
    """

    zone = zoneinfo.ZoneInfo(timezone)
    fires = _cron_fires(cron)
    windows = []
    for start in _DST_WINDOWS:
        instants = []
        for offset in range(3):
            day = start + datetime.timedelta(days=offset)
            for hour, minute in fires:
                local = datetime.datetime(
                    day.year, day.month, day.day, hour, minute, tzinfo=zone
                )
                instants.append(local.astimezone(datetime.timezone.utc))
        windows.append(sorted(instants))
    return windows


def _conversation_instants(shop_label: str) -> set[datetime.datetime]:
    return {
        instant
        for window in _instants(
            _conversation_cron(shop_label), _conversation_timezone(shop_label)
        )
        for instant in window
    }


def test_the_busy_shops_walk_conversations_every_few_hours() -> None:
    """A busy shop walks once per its own repeat period, every other shop
    once."""

    repeats = tiktok_constants.CONVERSATION_REPEAT_HOURS_BY_SHOP
    for shop_label in definitions.SHOP_JOBS:
        fires = _cron_fires(_conversation_cron(shop_label))
        expected = 24 // repeats[shop_label] if shop_label in repeats else 1
        assert len(fires) == expected, shop_label


# The storefronts walked more than once a day: the seven measured as needing
# it, and es_ninja_kitchen as a precaution (two walks that would allow one a
# day, but fell 35% in a day). For each, the narrowest stretch of its own
# traffic the list's row cap has been seen to span, in hours, and the repeat
# it is walked at. Spelled out here rather than read
# from the constants, so dropping a shop, or stretching its repeat, fails this
# file instead of quietly redefining what the tests expect.
_MEASURED_HIGH_VOLUME_SHOPS = {
    "us_ninja_kitchen": (3.1, 1),
    "us_shark_home": (3.5, 2),
    "us_shark_beauty": (6.3, 3),
    "uk_ninja_kitchen": (4.9, 3),
    "uk_shark_home": (2.8, 1),
    "de_ninja_kitchen": (3.6, 1),
    "de_shark_clean": (19.0, 6),
    "es_ninja_kitchen": (50.9, 12),
}


def test_the_measured_busy_shops_are_all_high_volume() -> None:
    """Each of these repeats at the period it was sized for: seven because
    their cap covers too little of their own traffic for a walk a day, and
    es_ninja_kitchen as a precaution until four weeks of coverage settle it.

    Removing one would leave it walking once a day and losing conversations
    past its cap, while every cadence test still passed against the shorter
    set. Changing this list is a measurement decision, not a tidy-up.
    """

    assert tiktok_constants.HIGH_VOLUME_CONVERSATION_SHOPS == set(
        _MEASURED_HIGH_VOLUME_SHOPS
    )
    assert tiktok_constants.CONVERSATION_REPEAT_HOURS_BY_SHOP == {
        shop: repeat
        for shop, (_, repeat) in _MEASURED_HIGH_VOLUME_SHOPS.items()
    }


def test_every_repeat_leaves_the_safety_buffer() -> None:
    """The narrowest coverage seen covers the repeat plus the buffer, and the
    repeat divides the day so the walks are evenly spaced."""

    for shop_label, (coverage, repeat) in _MEASURED_HIGH_VOLUME_SHOPS.items():
        assert repeat * (1 + _SAFETY_BUFFER) <= coverage, shop_label
        assert not 24 % repeat, shop_label


def test_every_high_volume_shop_is_a_real_storefront() -> None:
    """A misspelt label would leave a busy shop silently walking once a day,
    letting conversations fall past its cap with nothing failing."""

    assert tiktok_constants.HIGH_VOLUME_CONVERSATION_SHOPS <= set(
        definitions.SHOP_JOBS
    )


def test_the_busy_shops_repeat_in_utc() -> None:
    """A clock change in a local timezone stretches or skips one gap by an hour.

    That hour comes out of the margin each repeat is sized to leave (an
    hourly shop's gap would double), so the repeating shops are scheduled in
    UTC, where every gap is exactly the repeat. Every other schedule keeps
    New York.
    """

    busy = tiktok_constants.HIGH_VOLUME_CONVERSATION_SHOPS
    for shop_label in definitions.SHOP_JOBS:
        expected = (
            "UTC" if shop_label in busy else definitions.EXECUTION_TIMEZONE
        )
        assert _conversation_timezone(shop_label) == expected, shop_label


def test_no_busy_gap_outruns_its_repeat_across_a_clock_change() -> None:
    """Every gap between a busy shop's walks, measured in elapsed time across
    both New York clock changes, is exactly that shop's repeat period. Walks
    bunched into one afternoon, or a repeat that does not divide the day,
    would leave one gap wider than the rest and fail here."""

    repeats = tiktok_constants.CONVERSATION_REPEAT_HOURS_BY_SHOP
    for shop_label, repeat in repeats.items():
        spacing = datetime.timedelta(hours=repeat)
        windows = _instants(
            _conversation_cron(shop_label), _conversation_timezone(shop_label)
        )
        for instants in windows:
            gaps = {b - a for a, b in zip(instants, instants[1:])}
            assert gaps == {spacing}, f"{shop_label}: {sorted(gaps)}"


def test_a_repeat_that_does_not_divide_the_day_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Five-hour walks would leave a four-hour gap across midnight."""

    monkeypatch.setitem(
        tiktok_constants.CONVERSATION_REPEAT_HOURS_BY_SHOP,
        "us_ninja_kitchen",
        5,
    )
    with pytest.raises(ValueError, match="does not divide 24"):
        tiktok_constants.schedule_cron("us_ninja_kitchen", "conversations")


def test_a_repeating_shop_needs_its_region_to_have_a_repeat_minute(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A region with no repeat minute would otherwise fail on a bare KeyError,
    or be given a minute another region already uses."""

    monkeypatch.setitem(
        tiktok_constants.CONVERSATION_REPEAT_HOURS_BY_SHOP,
        "fr_ninja_kitchen",
        6,
    )
    monkeypatch.setattr(
        tiktok_constants,
        "HIGH_VOLUME_CONVERSATION_SHOPS",
        tiktok_constants.HIGH_VOLUME_CONVERSATION_SHOPS | {"fr_ninja_kitchen"},
    )
    with pytest.raises(ValueError, match="no entry in"):
        tiktok_constants.schedule_cron("fr_ninja_kitchen", "conversations")


def test_no_conversation_walk_fires_with_another_region_or_job() -> None:
    """The regional stagger is the point of a slot, since the quota is shared
    across the app group. Compared as UTC instants over both clock changes,
    because the busy repeats run in UTC and everything else in New York, so
    an hour-and-minute comparison across the two would prove nothing.
    Storefronts of one region may share their slot."""

    others = {
        instant
        for schedule in definitions.schedules
        if not schedule.name.endswith("_conversations_cx_schedule")
        for window in _instants(
            str(schedule.cron_schedule), schedule.execution_timezone or "UTC"
        )
        for instant in window
    }
    by_region: dict[str, set[datetime.datetime]] = {}
    for shop_label in definitions.SHOP_JOBS:
        region = shop_label.split("_", 1)[0]
        by_region.setdefault(region, set()).update(
            _conversation_instants(shop_label)
        )
    regions = sorted(by_region)
    for i, first in enumerate(regions):
        assert not by_region[first] & others, first
        for second in regions[i + 1 :]:
            shared = by_region[first] & by_region[second]
            assert not shared, f"{first} and {second}: {sorted(shared)}"


@pytest.mark.parametrize("label", ["us", "uk", "us_unknown_brand", ""])
@pytest.mark.parametrize("dataset", ["conversations", "orders"])
def test_a_cron_is_only_given_for_a_registered_storefront(
    label: str, dataset: str
) -> None:
    """A bare region would parse as a shop label and get the once-daily
    conversation cron, silently under-scheduling a busy storefront."""

    with pytest.raises(ValueError, match="not a storefront label"):
        definitions.constants.schedule_cron(label, dataset)
