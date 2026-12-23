"""In this module are tests for the module `_unis_family`.

Three groups here are load bearing rather than routine.

The name tests: the cycle count archive holds 943 files under at least eight
naming shapes, 26 of them prefixed `Error_`, `Bad_` or `badname-`, and 499
carrying a timestamp after the date. A glob or a date pattern one character
loose either loads a rejected file or silently skips the majority of the
archive.

The column tests: `snowflake.Client._assemble_copy_into` joins the target
column names into the `COPY INTO` unquoted and matches the CSV's header by a
bare `strip().lower()`, so a declared name that is not what
`normalize_column_name` produces either breaks the SQL or loads the column
as all-NULL - and NULL is the silent half. `utils.to_snake_case` mangles two
of these headers, which is exactly how the deprecated cycle count table came
to be 94% NULL without anyone noticing.

The DDL tests: the column lists in `_constants` are duplicated from the two
`create_table_*.sql` scripts so the asset check can run without a Snowflake
round trip, and these are what stop the two copies drifting apart.
"""

import datetime
import fnmatch
import pathlib
import re
from typing import Final, Union
from unittest import mock

import pandas as pd
import pytest

from sharkninja.common import utils
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import _unis_family
from tests.unit.third_party_logistics import _replacing

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_SQL_DIR: Final = pathlib.Path(_constants.__file__).parent / "sql"


def _ddl_columns(identifier: str) -> list[str]:
    """The column names one `create_table_*.sql` script declares, in order."""
    text = (_SQL_DIR / f"create_table_{identifier}.sql").read_text()
    body = text.split("(", 1)[1].rsplit(")", 1)[0]
    return [
        line.strip().split()[0]
        for line in body.splitlines()
        if line.strip() and not line.strip().startswith(("/*", "*", "--"))
    ]


@pytest.mark.parametrize(
    "identifier", [c.identifier for c in _constants.UNIS_MIGRATED_CONFIGS]
)
def test_declared_columns_match_the_ddl(identifier: str) -> None:
    """A config's column list is exactly what its SQL script declares.

    The constant is duplicated from the script so the asset check can
    compare a delivery against it without a Snowflake round trip. This is
    what stops the copies drifting.
    """
    expected = list(_constants.unis_columns(identifier))
    assert _ddl_columns(identifier) == expected + [
        "_loaded_at",
        "_file_name",
    ]


@pytest.mark.parametrize(
    "identifier", [c.identifier for c in _constants.UNIS_MIGRATED_CONFIGS]
)
def test_ddl_stamped_columns_come_last_in_order(identifier: str) -> None:
    """`_loaded_at` and `_file_name` are the last two columns, in that order.

    `snowflake.Client._assemble_copy_into` appends their expressions after
    the mapped source columns, in the order it meets them in the table's
    column list. Declared anywhere but last, or in the other order, and
    every value after them shifts into the wrong column - positionally,
    with no error raised.
    """
    assert _ddl_columns(identifier)[-2:] == ["_loaded_at", "_file_name"]


def test_the_glob_excludes_the_archives_rejected_files() -> None:
    """`Error_`, `Bad_` and `badname-` files are not listed at all.

    26 of the 943 files in the cycle count archive carry one of those
    prefixes. Anchoring the glob on the report's own stem is what keeps
    them out, rather than a rejected delivery being loaded as if it were
    the day's data.
    """
    config = _constants.unis_config("unis_cyclecount_migrated")
    for name in (
        "Error_comparisonReport_2026_01_05.xlsx",
        "Bad_comparisonReport_2025_11_02.xlsx",
        "badname-comparisonReport_2025_10_01.xlsx",
    ):
        assert not fnmatch.fnmatch(name, config.pattern), name


def test_the_glob_admits_both_real_shapes() -> None:
    """Both the plain and the timestamped name are listed.

    The timestamped shape is the majority of the archive - 499 files
    against 360 - so a glob that missed it would skip most of any
    backfill.
    """
    config = _constants.unis_config("unis_cyclecount_migrated")
    for name in (
        "comparisonReport_2026_09_01.xlsx",
        "comparisonReport_2026_09_01-20260901154207.xlsx",
    ):
        assert fnmatch.fnmatch(name, config.pattern), name


@pytest.mark.parametrize(
    ("identifier", "file_name", "expected"),
    [
        (
            "unis_cyclecount_migrated",
            "comparisonReport_2026_09_01.xlsx",
            "2026-09-01",
        ),
        (
            "unis_cyclecount_migrated",
            "comparisonReport_2026_09_01-20260901154207.xlsx",
            "2026-09-01",
        ),
        (
            "unis_inventory_migrated",
            "shark_ninja_daily_inventory_report_2026-09-07_.xlsx",
            "2026-09-07",
        ),
    ],
)
def test_delivery_date_reads_the_date_the_name_carries(
    identifier: str, file_name: str, expected: str
) -> None:
    """The two reports spell the date differently, and one appends a time.

    Cycle count uses underscores and may carry a fourteen digit timestamp
    after the date; inventory uses hyphens and a trailing underscore. A
    partition key is only ever compared against this, so reading either
    one wrongly means the partition finds no file.
    """
    config = _constants.unis_config(identifier)
    assert (
        _unis_family.delivery_date(file_name, config.file_dates.pattern)
        == expected
    )


def test_delivery_date_is_none_for_a_malformed_name() -> None:
    """A name carrying no readable date is skipped rather than guessed at.

    The cycle count archive holds several, including
    `comparisonReport.9.30.24.xlsx`.
    """
    config = _constants.unis_config("unis_cyclecount_migrated")
    assert (
        _unis_family.delivery_date(
            "comparisonReport.9.30.24.xlsx", config.file_dates.pattern
        )
        is None
    )


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("Count Qty", "count_qty"),
        ("Lot No.", "lot_no"),
        ("# Pallets", "pallets"),
        ("Item Diff Base Qty", "item_diff_base_qty"),
        ("GoodsType", "goods_type"),
        ("Created Time", "created_time"),
    ],
)
def test_normalize_column_name(header: str, expected: str) -> None:
    """A delivered header becomes the name the table declares.

    Spaces, dots and a leading `#` all have to go: the target names are
    joined into the `COPY INTO` unquoted, so `Lot No.` would emit invalid
    SQL.
    """
    assert _unis_family.normalize_column_name(header) == expected


def test_every_renamed_header_targets_a_declared_column() -> None:
    """Each rename maps a mangled name onto one the table declares.

    Both halves matter. If the target were not declared the value would
    have nowhere to land and would load as NULL; if the source were also
    declared the table would carry the column twice.
    """
    for identifier, renames in _constants.UNIS_HEADER_RENAMES.items():
        declared = _constants.unis_columns(identifier)
        for source_name, target_name in renames.items():
            assert target_name in declared, (identifier, target_name)
            assert source_name not in declared, (identifier, source_name)


def test_the_renames_are_the_ones_to_snake_case_mangles() -> None:
    """Each rename's source is what `normalize_column_name` really produces.

    Written against the real headers rather than the mangled strings, so
    that fixing `utils.to_snake_case` makes this fail and points at the
    renames to delete, instead of leaving a workaround nobody removes.
    """
    mangled = {
        "unis_cyclecount_migrated": "WHTitle",
        "unis_inventory_migrated": "LPConfiguration",
    }
    for identifier, header in mangled.items():
        produced = _unis_family.normalize_column_name(header)
        assert produced in _constants.UNIS_HEADER_RENAMES[identifier]


def _read(
    tmp_path: pathlib.Path, frame: pd.DataFrame, identifier: str
) -> pd.DataFrame:
    """`read_report`'s frame for a workbook written to a temporary file."""
    config = _constants.unis_config(identifier)
    path = tmp_path / "book.xlsx"
    frame.to_excel(path, sheet_name=config.sheet_name, index=False)
    return _unis_family.read_report(mock.Mock(), path, config)


def test_read_report_keeps_every_column_as_text(
    tmp_path: pathlib.Path,
) -> None:
    """A leading-zero code is not silently turned into a number."""
    frame = _read(
        tmp_path,
        pd.DataFrame({"Item": ["007"], "Count Qty": ["10"]}),
        "unis_cyclecount_migrated",
    )
    assert frame["item"].tolist() == ["007"]
    assert frame["count_qty"].tolist() == ["10"]


def test_read_report_nulls_a_literal_na(tmp_path: pathlib.Path) -> None:
    """A delivered `NA` becomes NULL, as the deprecated pipeline makes it.

    That pipeline converts the workbook to CSV with pandas before loading,
    so pandas' NA vocabulary is already NULL by the time its rows land -
    `UNIS_INVENTORY` holds no such literal anywhere in its history. Keeping
    the text here would differ from it on every delivery that carries one.
    """
    frame = _read(
        tmp_path,
        pd.DataFrame({"Item": ["A", "B"], "Status": ["NA", "N/A"]}),
        "unis_cyclecount_migrated",
    )
    assert frame["status"].isna().all()


def test_read_report_strips_a_value_and_nulls_a_blank_one(
    tmp_path: pathlib.Path,
) -> None:
    """A padded value is trimmed and a whitespace-only one becomes NULL.

    The deprecated pipeline did both, which is what lets the inventory
    report be compared against `UNIS_INVENTORY` row for row.
    """
    frame = _read(
        tmp_path,
        pd.DataFrame({"Item": ["A ", "B"], "Status": [" ", "ok"]}),
        "unis_cyclecount_migrated",
    )
    assert frame["item"].tolist() == ["A", "B"]
    assert frame["status"].isna().tolist() == [True, False]


def test_read_report_maps_a_mangled_header_onto_the_declared_name(
    tmp_path: pathlib.Path,
) -> None:
    """`WHTitle` lands in `wh_title`, not in `wht_itle`.

    Without the mapping the value would have no target column and would
    load as NULL - the same silent loss that made the deprecated cycle
    count table 94% empty.
    """
    frame = _read(
        tmp_path,
        pd.DataFrame({"Item": ["A"], "WHTitle": ["a-warehouse"]}),
        "unis_cyclecount_migrated",
    )
    assert "wh_title" in frame.columns
    assert "wht_itle" not in frame.columns
    assert frame["wh_title"].tolist() == ["a-warehouse"]


def test_read_report_adds_nothing_to_the_row(
    tmp_path: pathlib.Path,
) -> None:
    """The frame carries the report's own columns and nothing else.

    `_loaded_at` and `_file_name` are stamped by
    `snowflake.Client.copy_file_into_table`, not written into the CSV.
    """
    frame = _read(
        tmp_path,
        pd.DataFrame({"Item": ["A"], "Count Qty": ["1"]}),
        "unis_cyclecount_migrated",
    )
    assert list(frame.columns) == ["item", "count_qty"]


def test_read_report_tolerates_a_header_only_delivery(
    tmp_path: pathlib.Path,
) -> None:
    """A delivery with no rows yields an empty frame rather than raising.

    A day with no cycle counts is a real outcome, and appending nothing is
    the right answer for it.
    """
    frame = _read(
        tmp_path,
        pd.DataFrame({"Item": [], "Count Qty": []}),
        "unis_cyclecount_migrated",
    )
    assert frame.empty
    assert list(frame.columns) == ["item", "count_qty"]


def test_the_cyclecount_table_does_not_mirror_the_deprecated_one() -> None:
    """The cycle count columns are the report's, not the old table's.

    Deliberate, and the one place this module departs from every other
    `_migrated` table. `UNIS_CYCLECOUNT` declares `LOCATIONNAME` and ten
    more that the workbook has not sent since at least 2025-06-24, which
    is why 887,151 of its 942,098 rows are NULL in all eleven. Declaring
    those names again would reproduce the fault, so this asserts they are
    absent.
    """
    declared = _constants.unis_columns("unis_cyclecount_migrated")
    for abandoned in (
        "locationname",
        "itemspecname",
        "itemspecdesc",
        "titlename",
        "diffeaqty",
        "currentinvqty",
        "createdwhen",
        "iseffective",
        "isemptylocation",
    ):
        assert abandoned not in declared, abandoned


@pytest.mark.parametrize(
    ("identifier", "start"),
    [
        # The first file in the current 22-column layout.
        ("unis_cyclecount_migrated", "2025-06-24"),
        # The first date the archive holds.
        ("unis_inventory_migrated", "2025-01-29"),
    ],
)
def test_each_report_starts_where_its_history_can_be_replayed(
    identifier: str, start: str
) -> None:
    """Tests each report's own first partition."""
    config = _constants.unis_config(identifier)

    assert (
        _unis_family.partitions_def(config).get_first_partition_key() == start
    )


# Real names from `UNIS_*` and `UNIS_*_MIGRATED`, the odd ones included.
_STORED_NAMES: Final = {
    "unis_inventory_migrated": (
        "shark_ninja_daily_inventory_report_2026-09-28_.xlsx",
        "shark_ninja_daily_inventory_report_2026-01-20_.csv",
        "shark_ninja_daily_inventory_report_2026-01-20_090000269.csv",
        "shark_ninja_daily_inventory_report_2025-01-18.csv",
        "shark_ninja_daily_inventory_report_email_backup_2026-01-09_091053853.csv",
        "Original_shark_ninja_daily_inventory_report_2025-02-20_.csv",
        "1028_2025-01-21_212112184.csv",
        "Inventory Backup Service_2025-01-21_230852710.csv",
    ),
    "unis_cyclecount_migrated": (
        "comparisonReport_2026_09_28.xlsx",
        "comparisonReport_2026_09_01-20260901154207.xlsx",
        "comparisonReport_2025_11_21.csv",
        "comparisonReport_2025_11_21-24.csv",
        "comparisonRepot_2026_08_12.csv",
    ),
}
# The scopes the replace-by-scope validation measured, as regexes.
_VALIDATED: Final = {
    "unis_inventory_migrated": (
        r"^shark_ninja_daily_inventory_report_(\d{4}-\d{2}-\d{2})",
        "%Y-%m-%d",
    ),
    "unis_cyclecount_migrated": (
        r"^comparisonReport_(\d{4}_\d{2}_\d{2})",
        "%Y_%m_%d",
    ),
}


@pytest.mark.parametrize("identifier", list(_STORED_NAMES))
def test_the_scope_selects_what_the_validated_regex_did(
    identifier: str,
) -> None:
    """Tests the prunable prefix selects exactly the names the regex did,
    for every date either reads or a malformed name mentions."""
    config = _constants.unis_config(identifier)
    names = _STORED_NAMES[identifier]
    pattern, date_format = _VALIDATED[identifier]
    by_regex = {
        name: _replacing.regex_date(name, pattern, date_format)
        for name in names
    }
    dates = {date for date in by_regex.values() if date} | {
        datetime.date(2025, 1, 21),
        datetime.date(2026, 1, 9),
        datetime.date(2025, 2, 20),
        datetime.date(2026, 8, 12),
    }

    for date in sorted(dates):
        assert _replacing.selected(
            _unis_family.replacement(config), date.isoformat(), names
        ) == [name for name in names if by_regex[name] == date], date


_NEXT_DAY_NAMES: Final = {
    "unis_inventory_migrated": (
        "shark_ninja_daily_inventory_report_2026-01-21_090000269.csv",
    ),
    "unis_cyclecount_migrated": ("comparisonReport_2026_09_29.xlsx",),
}


@pytest.mark.parametrize("identifier", list(_STORED_NAMES))
def test_the_scope_prefix_agrees_with_the_delivery_pattern(
    identifier: str,
) -> None:
    """Tests a partition's scope selects exactly the names the config's own
    date pattern gives that date."""
    config = _constants.unis_config(identifier)
    # With a next-day delivery each, so a prefix too short to tell the
    # days apart fails.
    names = (*_STORED_NAMES[identifier], *_NEXT_DAY_NAMES[identifier])
    by_pattern = {
        name: _unis_family.delivery_date(name, config.file_dates.pattern)
        for name in names
    }

    for date in sorted({date for date in by_pattern.values() if date}):
        assert _replacing.selected(
            _unis_family.replacement(config), date, names
        ) == [name for name in names if by_pattern[name] == date], date


@pytest.mark.parametrize("check", _replacing.CHECKS)
@pytest.mark.parametrize(
    ("identifier", "delivered", "outside"),
    [
        (
            "unis_cyclecount_migrated",
            "comparisonReport_2026_09_01-20260901154207.xlsx",
            [
                "comparisonReport_2026_08_31.xlsx",
                "comparisonReport_2026_09_02.xlsx",
                "comparisonRepot_2026_09_01.csv",
            ],
        ),
        (
            "unis_inventory_migrated",
            "shark_ninja_daily_inventory_report_2026-09-01_.xlsx",
            [
                "shark_ninja_daily_inventory_report_2026-08-31_.xlsx",
                "shark_ninja_daily_inventory_report_2026-09-02_.xlsx",
                "1_2026-09-01_shark_ninja_daily_inventory_report.csv",
            ],
        ),
    ],
)
def test_a_load_replaces_only_its_dates_rows(
    identifier: str,
    delivered: str,
    outside: list[str],
    check: _replacing.Check,
    tmp_path: pathlib.Path,
) -> None:
    """Tests both reports against each replacement check."""
    config = _constants.unis_config(identifier)
    check(
        _replacing.Report(
            assets=_unis_family.build_report_assets(config),
            partition_key="2026-09-01",
            file_name_column="_file_name",
            column=config.columns[0],
            delivered=delivered,
            stored=delivered,
            outside=outside,
        ),
        tmp_path,
    )


def test_both_reports_read_their_own_directory_and_archive() -> None:
    """Each report's archive is the inbox's name under `/Archive`.

    `find_delivered_file` searches the inbox and then the archive, and the
    two pipelines this replaces move deliveries between exactly those two,
    so a mismatch here means a backfill finds nothing.
    """
    for config in _constants.UNIS_MIGRATED_CONFIGS:
        assert config.archive_directory == f"Archive/{config.remote_directory}"


def test_every_date_pattern_captures_three_groups() -> None:
    """`delivery_date` joins the groups with hyphens, so there must be three."""
    for config in _constants.UNIS_MIGRATED_CONFIGS:
        assert (
            re.compile(config.file_dates.pattern).groups == 3
        ), config.identifier


def _attributes(filename: str, st_mtime: Union[int, None]) -> mock.Mock:
    """A stand-in for one entry of an SFTP listing."""
    attributes = mock.Mock()
    attributes.filename = filename
    attributes.st_mtime = st_mtime
    return attributes


# Both shapes the cycle count report delivers a single date under. `-` (0x2D)
# sorts before `.` (0x2E), so a filename sort puts the timestamped variant
# first and the plain one last - the reason ordering is by `st_mtime`.
_TIMESTAMPED: Final = "comparisonReport_2026_09_01-20260901154207.xlsx"
_PLAIN: Final = "comparisonReport_2026_09_01.xlsx"


def test_a_filename_sort_would_disagree_with_a_recency_sort() -> None:
    """The premise of the test below, asserted rather than assumed.

    If these two names ever stop disagreeing, the ordering test that follows
    proves nothing and this one says so.
    """
    assert sorted([_PLAIN, _TIMESTAMPED])[-1] == _PLAIN


@pytest.mark.parametrize(
    "newest",
    [_TIMESTAMPED, _PLAIN],
    ids=["timestamped resend", "plain resend"],
)
def test_matching_names_end_with_the_most_recently_delivered(
    newest: str,
) -> None:
    """The last name is the newest delivery, whichever shape it takes.

    A resend arrives under either shape, and the tables append, so
    `find_delivered_file` loads only the last of them. Ordering by filename
    would return the plain file both times and quietly load the superseded
    delivery for one of the two.
    """
    config = _constants.unis_config("unis_cyclecount_migrated")
    older = _TIMESTAMPED if newest == _PLAIN else _PLAIN
    listing = [
        _attributes(newest, st_mtime=1_760_000_100),
        _attributes(older, st_mtime=1_760_000_000),
    ]
    with mock.patch.object(
        _unis_family.sftp,
        "list_attr_tolerating_missing_directory",
        return_value=listing,
    ):
        names = _unis_family._matching_file_names(
            mock.Mock(),
            config,
            mock.Mock(),
            pathlib.Path("/Archive/CycleCount"),
            "2026-09-01",
        )

    assert names[-1] == newest
    assert len(names) == 2


def test_a_listing_entry_without_an_mtime_never_wins() -> None:
    """`st_mtime` is optional on an SFTP listing.

    An entry without one sorts oldest rather than raising, so a dateless
    entry cannot displace a delivery whose age is known.
    """
    config = _constants.unis_config("unis_cyclecount_migrated")
    listing = [
        _attributes(_PLAIN, st_mtime=1_760_000_000),
        _attributes(_TIMESTAMPED, st_mtime=None),
    ]
    with mock.patch.object(
        _unis_family.sftp,
        "list_attr_tolerating_missing_directory",
        return_value=listing,
    ):
        names = _unis_family._matching_file_names(
            mock.Mock(),
            config,
            mock.Mock(),
            pathlib.Path("/Archive/CycleCount"),
            "2026-09-01",
        )

    assert names == [_TIMESTAMPED, _PLAIN]


def test_the_delivered_name_is_escaped_before_it_reaches_the_copy() -> None:
    """An apostrophe in a delivered name must not break the `COPY`.

    `snowflake.Client._assemble_copy_into` interpolates the name it is given
    into a single-quoted SQL literal without escaping it, and that method is
    shared with every other pipeline, so the doubling is done here instead.
    Both report globs allow any character where the `*` is, so a conforming
    delivery could carry one. Doubling yields a valid literal and stores the
    original name, because nothing downstream escapes it again.
    """
    assert (
        utils.escape_sql_literal("comparisonReport_o'brien.xlsx")
        == "comparisonReport_o''brien.xlsx"
    )
    # A name without one is passed through untouched, so the ordinary case
    # stores exactly what the 3PL delivered.
    assert (
        utils.escape_sql_literal("comparisonReport_2026_09_01.xlsx")
        == "comparisonReport_2026_09_01.xlsx"
    )
