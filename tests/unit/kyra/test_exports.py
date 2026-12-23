"""Tests for picking Kyra's export files and reading their headers."""

import csv
import datetime

import pytest

from sharkninja.kyra import _constants, _exports
from tests.unit.kyra import _common

_DAY = "2026-10-30"


# Which keys are exports


@pytest.mark.parametrize(
    "name",
    [
        "sharkninja_full_export_2026-10-30-0630.csv",
        # One file in July was named for the minute it ran.
        "sharkninja_full_export_2026-07-15-1749.csv",
        # May-June 2026 exports were daily.
        "sharkninja_full_export_2026-06-30.csv",
    ],
)
def test_export_names_match(name: str) -> None:
    """parse_export accepts both hourly and daily export names."""
    assert _exports.parse_export(_common.s3_object(name)) is not None


@pytest.mark.parametrize(
    "key",
    [
        "kyra-exports/sharkninja_full_export_2026-06-04_from_2015-01-01.csv",
        "kyra-exports/sharkninja_full_export_2026-06-04_sample_10000.csv",
        "kyra-exports/sharkninja_postgres_full_export_2026-06-04.csv",
        "kyra-exports/.brand-posts-export-checkpoints/abc/part-00001.csv",
        "kyra-exports/sharkninja_full_export_2026-10-30-0630.csv.gz",
        "kyra-exports/sharkninja_full_export_2026-10-30-0630.csv\n",
        # Full-width digits: strptime reads them as 2026.
        "kyra-exports/sharkninja_full_export_\uff12\uff10\uff12\uff16-10-30.csv",
        "kyra-exports/sharkninja_full_export_2026-02-30.csv",
        "kyra-exports/sharkninja_full_export_2026-10-30-2561.csv",
        "sharkninja_full_export_2026-05-12.csv",
        "prod/order_status/kyra_order_status_20261030_132949.csv",
        "prod/tiktok_ads/ad_history/2026-07-01/16.csv.gz",
    ],
)
def test_other_keys_are_not_exports(key: str) -> None:
    """One-off pulls, checkpoints, root copies and our own exports are not."""
    obj = {"Key": key, "LastModified": _common.NOW, "Size": 1}
    assert _exports.parse_export(obj) is None


def test_export_time_comes_from_the_name() -> None:
    """Daily files count as midnight, so they sort before that day's hours."""
    daily = _exports.parse_export(
        _common.s3_object("sharkninja_full_export_2026-06-30.csv")
    )
    hourly = _exports.parse_export(
        _common.s3_object(_common.hourly("2026-06-30", "1830"))
    )
    assert daily and hourly
    assert daily.exported_at == datetime.datetime(2026, 6, 30)
    assert hourly.exported_at == datetime.datetime(2026, 6, 30, 18, 30)


# Listing


def test_listing_sorts_by_export_time_not_by_name() -> None:
    """As text, -1830.csv sorts before .csv; by time it comes after."""
    s3_client = _common.StubS3Client(
        [
            _common.s3_object(_common.hourly("2026-06-30", "1830")),
            _common.s3_object("sharkninja_full_export_2026-06-30.csv"),
            _common.s3_object(_common.hourly("2026-06-29", "2330")),
        ]
    )
    listing = _exports.list_exports(s3_client, "bucket", _common.NOW)
    assert [e.name for e in listing.exports] == [
        _common.hourly("2026-06-29", "2330"),
        "sharkninja_full_export_2026-06-30.csv",
        _common.hourly("2026-06-30", "1830"),
    ]


def test_an_impossible_date_is_unexpected_not_a_crash() -> None:
    """One bad name must not stop every other file from loading."""
    bad = "sharkninja_full_export_2026-02-30.csv"
    good = _common.hourly(_DAY)
    s3_client = _common.StubS3Client(
        [_common.s3_object(bad), _common.s3_object(good)]
    )
    listing = _exports.list_exports(s3_client, "bucket", _common.NOW)
    assert [e.name for e in listing.exports] == [good]
    assert listing.unexpected == [f"kyra-exports/{bad}"]


def test_listing_reports_only_recent_unexpected_names() -> None:
    """The listing flags a recent renamed export. It ignores June's pulls."""
    new_name = "sharkninja_full_export_2026-11-01T0030.csv"
    old_pull = "sharkninja_full_export_2026-06-04_sample_10000.csv"
    s3_client = _common.StubS3Client(
        [
            _common.s3_object(new_name, hours_ago=3),
            _common.s3_object(old_pull, hours_ago=24 * 150),
        ]
    )
    listing = _exports.list_exports(s3_client, "bucket", _common.NOW)
    assert listing.exports == []
    assert listing.unexpected == [f"kyra-exports/{new_name}"]
    assert listing.ignored == 1


# Which files load


def test_only_files_not_yet_loaded_are_picked() -> None:
    """The selection skips a loaded file. It picks every file after it."""
    files = _exports_for(
        _common.hourly(_DAY, "0030"),
        _common.hourly(_DAY, "0130"),
        _common.hourly(_DAY, "0230"),
    )
    picked = _exports.files_to_load(files, [files[0].name], is_prod=True)
    assert [f.name for f in picked] == [files[1].name, files[2].name]


def test_a_failed_older_file_is_picked_again() -> None:
    """A prod run retries a file not in the table, after newer ones load."""
    files = _exports_for(
        _common.hourly(_DAY, "0030"),
        _common.hourly(_DAY, "0130"),
    )
    picked = _exports.files_to_load(files, [files[1].name], is_prod=True)
    assert [f.name for f in picked] == [files[0].name]


def test_prod_loads_all_history_into_an_empty_table() -> None:
    """The first prod run starts from the oldest file."""
    files = _exports_for(
        *[_common.hourly(_DAY, f"{h:02}30") for h in range(5)]
    )
    picked = _exports.files_to_load(files, [], is_prod=True)
    assert picked == files


def test_non_prod_loads_only_the_newest_files() -> None:
    """Local and branch runs do not copy the whole history."""
    files = _exports_for(
        *[_common.hourly(_DAY, f"{h:02}30") for h in range(5)]
    )
    picked = _exports.files_to_load(files, [], is_prod=False)
    assert picked == files[-_constants.NON_PROD_MAX_FILES :]


def test_non_prod_takes_the_newest_unloaded_files_each_run() -> None:
    """A second dev run takes the newest files not yet loaded."""
    files = _exports_for(
        *[_common.hourly(_DAY, f"{h:02}30") for h in range(8)]
    )
    picked = _exports.files_to_load(files, [files[5].name], is_prod=False)
    assert picked == [files[4], files[6], files[7]]


def test_prod_loads_the_whole_backlog_in_one_run_oldest_first() -> None:
    """The first load and any catch-up finish in a single run."""
    start = datetime.date(2026, 1, 1)
    names = [
        _common.hourly(str(start + datetime.timedelta(days=d)), f"{h:02}30")
        for d in range(20)
        for h in range(24)
    ]
    files = _exports_for(*names)
    picked = _exports.files_to_load(files, [], is_prod=True)
    assert picked == files


# Re-uploads


def test_a_replaced_loaded_file_is_reported() -> None:
    """The run reports a loaded file that Kyra replaced in S3."""
    (export,) = _exports_for(_common.hourly(_DAY))
    loaded_at = export.last_modified - datetime.timedelta(hours=2)
    assert _exports.reuploaded([export], {export.name: loaded_at}) == [
        export.name
    ]


def test_the_same_upload_is_not_reported() -> None:
    """Rounding between S3 and Snowflake is not a re-upload."""
    (export,) = _exports_for(_common.hourly(_DAY))
    modified = export.last_modified - datetime.timedelta(milliseconds=400)
    assert not _exports.reuploaded([export], {export.name: modified})


def test_a_file_not_loaded_is_not_a_reupload() -> None:
    """Only files already in the table can be replaced."""
    (export,) = _exports_for(_common.hourly(_DAY))
    assert not _exports.reuploaded([export], {})
    assert not _exports.reuploaded([export], {export.name: None})


# Headers


def test_header_is_read_from_the_start_of_the_file_and_upper_cased() -> None:
    """Upper-cased so dbt can name the columns without quotes."""
    s3_client = _common.StubS3Client([], header="post_id,Post_URL\nx,y\n")
    assert _exports.read_header(s3_client, "b", "k") == ["POST_ID", "POST_URL"]
    assert s3_client.reads == [
        {
            "bucket": "b",
            "key": "k",
            "range": f"bytes=0-{_constants.HEADER_READ_BYTES - 1}",
        }
    ]


def test_header_handles_a_bom_crlf_and_quoted_names() -> None:
    """Kyra sends neither today, but a re-export could."""
    header = '﻿"post_id", platform ,"a,b"\r\nx\r\n'
    s3_client = _common.StubS3Client([], header=header)
    assert _exports.read_header(s3_client, "b", "k") == [
        "POST_ID",
        "PLATFORM",
        "A,B",
    ]


def test_a_file_without_a_header_line_fails_loudly() -> None:
    """A truncated or binary file must not load with no columns."""
    s3_client = _common.StubS3Client([], header="post_id,platform")
    with pytest.raises(ValueError, match="No header line"):
        _exports.read_header(s3_client, "b", "k")


@pytest.mark.parametrize(
    "header",
    [
        "post_id,,platform\n",
        "post_id,\n",
        "\n",
        "\r\n",
    ],
)
def test_a_column_without_a_name_fails_loudly(header: str) -> None:
    """Dropping it would load its field under no column."""
    s3_client = _common.StubS3Client([], header=header)
    with pytest.raises(ValueError, match="has no name"):
        _exports.read_header(s3_client, "b", "k")


def test_an_unclosed_quote_in_the_header_fails_loudly() -> None:
    """Lenient parsing would read the rest of the line as one name."""
    s3_client = _common.StubS3Client([], header='post_id,"platform\n')
    with pytest.raises(csv.Error):
        _exports.read_header(s3_client, "b", "k")


def test_columns_are_combined_across_headers_in_first_seen_order() -> None:
    """The union catches a column that appears part-way through a batch."""
    assert _exports.union_columns(
        [["A", "B"], ["A", "B", "C"], ["B", "D"]]
    ) == ["A", "B", "C", "D"]


def test_header_read_ending_inside_a_multibyte_character() -> None:
    """The ranged read can cut an emoji in the post text after the header."""
    body = "post_id,caption\n12," + "\u00e9" * 40_000
    raw = body.encode("utf-8")[: _constants.HEADER_READ_BYTES]
    # The read ends on the first byte of a two-byte character.
    assert raw[-1:] == b"\xc3"
    s3_client = _common.StubS3Client([])
    s3_client.header_bytes = raw
    assert _exports.read_header(s3_client, "b", "k") == ["POST_ID", "CAPTION"]


def _exports_for(*names: str) -> list[_exports.ExportFile]:
    files = [_exports.parse_export(_common.s3_object(n)) for n in names]
    return [f for f in files if f]
