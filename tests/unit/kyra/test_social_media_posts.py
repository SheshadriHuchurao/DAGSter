"""Tests for the Kyra social posts ingestion asset, run against stubs.

The rendered SQL is tested in ``test_social_media_posts_sql``.
"""

import datetime
import io
from typing import Any
from unittest import mock

import pytest

import dagster
from sharkninja.kyra import _constants, _exports
from sharkninja.kyra.assets import social_media_posts
from tests.unit.kyra import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_DAY = "2026-11-02"
_FILE_1 = _common.hourly(_DAY, "0830")
_FILE_2 = _common.hourly(_DAY, "0930")
_FILE_3 = _common.hourly(_DAY, "1030")
_OLD_FILE = _common.hourly("2026-11-01", "0030")
_PROD_AND_TEST = {
    "SOCIAL_MEDIA_POSTS": ["AUDIO_TYPE", "POST_ID", "_LOADED_AT"],
    "SOCIAL_MEDIA_POSTS_TEST": ["POST_ID", "PLATFORM"],
}


# Set-up and the happy path


def test_set_up_creates_everything_and_stages_only_kyras_prefix() -> None:
    """The stage never covers the bucket root, where our own exports live."""
    stub, _ = _common.materialize(_common.PROD_FEED, _s3(), _rows())
    assert stub.created_schema
    assert stub.scripts[:2] == ["create_file_format", "create_table"]
    assert stub.staged == [
        {
            "bucket": "sn-prod-kyra-data",
            "s3_prefix": "kyra-exports",
            "stage_name": _constants.STAGE_NAME,
        }
    ]
    assert stub.mappings("create_table") == [
        {"table_name": "SOCIAL_MEDIA_POSTS"}
    ]


def test_new_files_load_in_one_copy() -> None:
    """Only the files not in the table yet go in the batch, in one COPY."""
    rows = _rows(select_loaded_files=[_in_table(_FILE_1)])
    stub, result = _common.materialize(
        _common.PROD_FEED, _s3(_FILE_1, _FILE_2, _FILE_3), rows
    )
    (load,) = stub.mappings("load_files")
    assert load["file_list"] == f"'{_FILE_2}', '{_FILE_3}'"
    assert load["table_name"] == "SOCIAL_MEDIA_POSTS"
    assert stub.mappings("select_loaded_files") == [
        {"table_name": "SOCIAL_MEDIA_POSTS"}
    ]
    assert result.metadata["files_loaded"] == 2
    assert result.metadata["rows_loaded"] == 200
    assert result.metadata["latest_file"] == _FILE_3


def test_latest_file_is_by_export_time_not_by_name() -> None:
    """Snowflake returns results by name, where -1830.csv sorts before .csv."""
    daily = "sharkninja_full_export_2026-06-30.csv"
    evening = _common.hourly("2026-06-30", "1830")
    rows = _rows(
        select_copy_results=lambda c: sorted(_common.loaded_results(c))
    )
    _, result = _common.materialize(
        _common.PROD_FEED, _s3(daily, evening), rows
    )
    assert result.metadata["latest_file"] == evening


def test_the_table_file_time_is_read_as_utc() -> None:
    """Snowflake's time has no zone. As UTC it matches S3: no re-upload."""
    rows = _rows(select_loaded_files=[_in_table(_FILE_1)])
    stub, result = _common.materialize(_common.PROD_FEED, _s3(_FILE_1), rows)
    assert "load_files" not in stub.scripts
    assert result.metadata["files_loaded"] == 0


def test_files_are_loaded_in_batches() -> None:
    """One COPY per batch keeps each statement and transaction bounded."""
    start = datetime.date(2026, 10, 1)
    names = [
        _common.hourly(str(start + datetime.timedelta(days=d)), f"{h:02}30")
        for d in range(11)
        for h in range(24)
    ][:250]
    stub, result = _common.materialize(_common.PROD_FEED, _s3(*names), _rows())
    sizes = [
        len(m["file_list"].split(",")) for m in stub.mappings("load_files")
    ]
    assert sizes == [100, 100, 50]
    assert result.metadata["files_loaded"] == 250


def test_non_prod_loads_only_the_newest_files() -> None:
    """A branch deployment does not copy the whole history."""
    stub, _ = _common.materialize(
        _common.PROD_FEED,
        _s3(_OLD_FILE, _FILE_1, _FILE_2, _FILE_3),
        _rows(),
        is_prod=False,
    )
    (load,) = stub.mappings("load_files")
    assert _OLD_FILE not in load["file_list"]
    assert load["file_list"].count("'") == 2 * 3


# Columns


def test_a_new_header_column_is_added_upper_cased_and_quoted() -> None:
    """COPY would silently drop a column the table does not have."""
    s3_client = _s3(_FILE_1)
    s3_client.header = "post_id,platform,username,post_url,post_region\n"
    stub, result = _common.materialize(_common.PROD_FEED, s3_client, _rows())
    assert stub.mappings("add_column") == [
        {"table_name": "SOCIAL_MEDIA_POSTS", "column_name": '"POST_REGION"'}
    ]
    assert result.metadata["columns_added"].value == ["POST_REGION"]
    assert stub.scripts.index("add_column") < stub.scripts.index("load_files")


def test_a_column_kyra_stopped_sending_stays_and_is_reported() -> None:
    """The column stays. It is NULL for the new rows."""
    rows = _rows()
    rows["select_table_columns"] = rows["select_table_columns"] + [
        ("INFLUENCER_FEE",)
    ]
    stub, result = _common.materialize(_common.PROD_FEED, _s3(_FILE_1), rows)
    assert "add_column" not in stub.scripts
    assert result.metadata["columns_missing"].value == ["INFLUENCER_FEE"]


def test_an_empty_table_gets_every_header_column() -> None:
    """The first run builds the table's columns from the files."""
    rows = _rows(select_table_columns=[("_FILE_NAME",), ("_LOADED_AT",)])
    stub, _ = _common.materialize(_common.PROD_FEED, _s3(_FILE_1), rows)
    assert [m["column_name"] for m in stub.mappings("add_column")] == [
        '"POST_ID"',
        '"PLATFORM"',
        '"USERNAME"',
        '"POST_URL"',
    ]


def test_the_test_table_gets_the_prod_columns_its_files_lack() -> None:
    """dbt reads both tables the same way, so prod's columns must be there."""
    rows = _rows(select_table_columns=_columns_by_table(_PROD_AND_TEST))
    stub, result = _common.materialize(
        _common.STAGING_FEED, _s3(_FILE_1), rows
    )
    assert stub.mappings("select_table_columns")[:2] == [
        {"schema_name": "KYRA", "table_name": "SOCIAL_MEDIA_POSTS"},
        {"schema_name": "KYRA_TEST", "table_name": "SOCIAL_MEDIA_POSTS_TEST"},
    ]
    assert stub.mappings("add_column") == [
        {"table_name": "SOCIAL_MEDIA_POSTS_TEST", "column_name": c}
        for c in ['"AUDIO_TYPE"', '"USERNAME"', '"POST_URL"']
    ]
    # columns_added lists only the columns from Kyra's files. Copied columns
    # do not show a change in those files.
    assert result.metadata["columns_added"].value == ["USERNAME", "POST_URL"]


def test_the_test_table_gets_prod_columns_with_no_new_files() -> None:
    """A run with no new files still copies a new prod column."""
    rows = _rows(
        select_table_columns=_columns_by_table(_PROD_AND_TEST),
        select_loaded_files=[_in_table(_FILE_1)],
    )
    stub, _ = _common.materialize(_common.STAGING_FEED, _s3(_FILE_1), rows)
    assert "load_files" not in stub.scripts
    assert [m["column_name"] for m in stub.mappings("add_column")] == [
        '"AUDIO_TYPE"'
    ]


def test_the_test_table_copies_nothing_without_a_prod_table(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A branch run before the prod asset has no prod table. It warns."""
    rows = _rows(
        select_table_columns=_columns_by_table(
            {"SOCIAL_MEDIA_POSTS_TEST": ["POST_ID", "PLATFORM", "USERNAME"]}
        )
    )
    stub, _ = _common.materialize(_common.STAGING_FEED, _s3(_FILE_1), rows)
    assert [m["column_name"] for m in stub.mappings("add_column")] == [
        '"POST_URL"'
    ]
    assert "Copied no columns: KYRA.SOCIAL_MEDIA_POSTS" in caplog.text


def test_the_prod_table_reads_no_other_table() -> None:
    """Only the test feed copies columns."""
    stub, _ = _common.materialize(_common.PROD_FEED, _s3(_FILE_1), _rows())
    assert stub.mappings("select_table_columns") == [
        {"schema_name": "KYRA", "table_name": "SOCIAL_MEDIA_POSTS"}
    ]


# Failures


def test_a_rejected_file_fails_the_run_after_the_good_ones_load() -> None:
    """The good file stays loaded. The next run tries the bad one again."""

    def results(client: _common.StubClient) -> list[tuple]:
        del client
        return [
            (_FILE_1, "LOADED", 100, 100, 0, None),
            (_FILE_2, "LOAD_FAILED", 50, 0, 1, "Numeric value '[]'"),
        ]

    with pytest.raises(dagster.Failure) as failure:
        _common.materialize(
            _common.PROD_FEED,
            _s3(_FILE_1, _FILE_2),
            _rows(select_copy_results=results),
        )
    assert _FILE_2 in str(failure.value.description)
    assert _FILE_1 not in str(failure.value.description)
    assert failure.value.allow_retries is False
    assert failure.value.metadata["files_loaded"].value == 1


@pytest.mark.parametrize(
    "bad_header",
    [b"post_id,platform", b"post_id\rplatform,username\n1,2\n"],
    ids=["no newline", "stray carriage return"],
)
def test_a_file_without_a_header_fails_alone(bad_header: bytes) -> None:
    """The other files still load, so one bad file cannot stall the feed."""
    s3_client = _s3(_FILE_1, _FILE_2)
    get_object = s3_client.get_object

    def headerless(**request: str) -> dict[str, Any]:
        if request["Key"].endswith(_FILE_2):
            return {"Body": io.BytesIO(bad_header)}
        return get_object(**request)

    s3_client.get_object = headerless  # type: ignore[method-assign]
    with pytest.raises(dagster.Failure) as failure:
        _common.materialize(_common.PROD_FEED, s3_client, _rows())
    assert _FILE_2 in str(failure.value.description)
    assert failure.value.metadata["files_loaded"].value == 1
    assert failure.value.allow_retries is False


def test_an_empty_file_fails_alone_without_an_s3_read() -> None:
    """A ranged GET of a zero-byte object fails, so it is never made."""
    s3_client = _common.StubS3Client(
        [_common.s3_object(_FILE_1, size=0), _common.s3_object(_FILE_2)]
    )
    with pytest.raises(dagster.Failure) as failure:
        _common.materialize(_common.PROD_FEED, s3_client, _rows())
    assert _FILE_1 in str(failure.value.description)
    assert failure.value.metadata["files_loaded"].value == 1
    assert [r["key"] for r in s3_client.reads] == [f"kyra-exports/{_FILE_2}"]


def test_a_file_copy_skipped_but_not_in_the_table_fails_the_run() -> None:
    """Snowflake's load history has the file. The table has no rows from it."""

    def results(client: _common.StubClient) -> list[tuple]:
        del client
        return [(_FILE_1, "LOADED", 100, 100, 0, None)]

    with pytest.raises(dagster.Failure) as failure:
        _common.materialize(
            _common.PROD_FEED,
            _s3(_FILE_1, _FILE_2),
            _rows(select_copy_results=results),
        )
    assert _FILE_2 in str(failure.value.description)
    assert _FILE_1 not in str(failure.value.description)
    assert failure.value.metadata["files_failed"].value == 1


def test_no_new_files_loads_nothing_and_still_runs_the_checks() -> None:
    """A run with nothing to load is not an error by itself."""
    rows = _rows(select_loaded_files=[_in_table(_FILE_1)])
    stub, result = _common.materialize(_common.PROD_FEED, _s3(_FILE_1), rows)
    assert "load_files" not in stub.scripts
    assert result.metadata["files_loaded"] == 0
    assert _checks(result)["is_fresh"].passed


# Checks


def test_freshness_fails_when_kyra_stops_sending() -> None:
    """A blocking freshness failure fails the run."""
    rows = _rows(select_loaded_files=[_in_table(_FILE_1, hours_ago=9)])
    _, result = _common.materialize(
        _common.PROD_FEED, _s3(_FILE_1, hours_ago=9), rows
    )
    check = _checks(result)["is_fresh"]
    assert not check.passed
    assert check.severity == dagster.AssetCheckSeverity.ERROR


def test_a_reuploaded_old_file_does_not_make_a_stale_feed_fresh() -> None:
    """Freshness is the upload time of the newest export by name."""
    s3_client = _common.StubS3Client(
        [
            _common.s3_object(_OLD_FILE, hours_ago=1),
            _common.s3_object(_FILE_1, hours_ago=9),
        ]
    )
    loaded = [_in_table(n, hours_ago=48) for n in (_OLD_FILE, _FILE_1)]
    rows = _rows(select_loaded_files=loaded)
    _, result = _common.materialize(_common.PROD_FEED, s3_client, rows)
    assert not _checks(result)["is_fresh"].passed


def test_freshness_is_measured_when_the_bucket_was_listed() -> None:
    """A six-hour backfill must not make a healthy feed look stale."""
    s3_client = _common.StubS3Client([_common.s3_object(_FILE_1, hours_ago=3)])
    listing = _exports.list_exports(s3_client, "bucket", _common.NOW)
    with mock.patch.object(
        social_media_posts,
        "_now",
        return_value=_common.NOW + datetime.timedelta(hours=6),
    ):
        check = social_media_posts._freshness_check(listing, _common.NOW)
    assert check.passed


def test_freshness_fails_when_the_bucket_has_no_exports() -> None:
    """No export files under the prefix fails the check."""
    _, result = _common.materialize(_common.PROD_FEED, _s3(), _rows())
    assert not _checks(result)["is_fresh"].passed


def test_row_count_check_warns_on_a_truncated_export() -> None:
    """A snapshot far smaller than the last would trigger soft-deletes."""
    rows = _rows(
        select_loaded_files=[_in_table(_FILE_1, rows=100)],
        select_copy_results=[(_FILE_2, "LOADED", 80, 80, 0, None)],
    )
    _, result = _common.materialize(
        _common.PROD_FEED, _s3(_FILE_1, _FILE_2), rows
    )
    check = _checks(result)["row_count_is_steady"]
    assert not check.passed
    assert check.severity == dagster.AssetCheckSeverity.WARN
    assert check.metadata["latest_rows"].value == 80


def test_row_count_check_compares_snapshots_by_export_time() -> None:
    """By name, 2026-06-30.csv would be newer than that day's -1830.csv."""
    daily = "sharkninja_full_export_2026-06-30.csv"
    evening = _common.hourly("2026-06-30", "1830")
    rows = _rows(
        select_loaded_files=[
            _in_table(daily, rows=100),
            _in_table(evening, rows=80),
        ]
    )
    _, result = _common.materialize(
        _common.PROD_FEED, _s3(daily, evening), rows
    )
    check = _checks(result)["row_count_is_steady"]
    assert check.metadata["latest_rows"].value == 80
    assert check.metadata["previous_rows"].value == 100


def test_row_count_check_reads_a_snapshot_gone_from_s3() -> None:
    """The table still holds the older snapshot, so the check compares it."""
    rows = _rows(
        select_loaded_files=[_in_table(_FILE_1, rows=100)],
        select_copy_results=[(_FILE_2, "LOADED", 80, 80, 0, None)],
    )
    _, result = _common.materialize(_common.PROD_FEED, _s3(_FILE_2), rows)
    check = _checks(result)["row_count_is_steady"]
    assert not check.passed
    assert check.metadata["previous_rows"].value == 100


def test_row_count_check_passes_with_a_single_snapshot() -> None:
    """Nothing to compare against on the first file."""
    rows = _rows(select_loaded_files=[_in_table(_FILE_1)])
    _, result = _common.materialize(_common.PROD_FEED, _s3(_FILE_1), rows)
    assert _checks(result)["row_count_is_steady"].passed


def test_the_staging_feed_has_no_checks() -> None:
    """Kyra's staging feed arrives in irregular batches."""
    stub, result = _common.materialize(
        _common.STAGING_FEED, _s3(hours_ago=200), _rows()
    )
    assert not result.check_results
    assert stub.staged[0]["bucket"] == "sn-test-kyra-data"


def test_only_the_production_asset_declares_checks() -> None:
    """Only is_fresh blocks, so only a stale feed fails the run."""
    prod, staging = social_media_posts.ASSETS
    assert {c.name: c.blocking for c in prod.check_specs} == {
        "is_fresh": True,
        "row_count_is_steady": False,
    }
    assert not list(staging.check_specs)


# Warnings a person acts on


def test_renamed_and_reuploaded_files_are_warned_about(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Neither loads, so a warning is the only sign of either."""
    renamed = "sharkninja_full_export_2026-11-02T0030.csv"
    s3_client = _common.StubS3Client(
        [
            _common.s3_object(_FILE_1, hours_ago=1),
            _common.s3_object(renamed, hours_ago=1),
        ]
    )
    rows = _rows(select_loaded_files=[_in_table(_FILE_1, hours_ago=48)])
    with caplog.at_level("WARNING", logger="test"):
        stub, _ = _common.materialize(_common.PROD_FEED, s3_client, rows)
    assert "load_files" not in stub.scripts
    text = caplog.text
    assert "do not match the expected name" in text
    assert renamed in text
    assert "re-uploaded 1 file(s)" in text


def test_the_clock_is_utc_and_tests_are_not_prod() -> None:
    """S3 times are UTC-aware, so the comparison clock must be too."""
    assert social_media_posts._now().tzinfo == datetime.timezone.utc
    assert social_media_posts._is_prod() is False


def test_non_prod_says_older_files_wait_for_a_later_run(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Outside prod each run loads the newest 3 files. The rest wait."""
    with caplog.at_level("INFO", logger="test"):
        _common.materialize(
            _common.PROD_FEED,
            _s3(_OLD_FILE, _FILE_1, _FILE_2, _FILE_3),
            _rows(),
            is_prod=False,
        )
    assert "Outside prod a run loads the newest 3 files; 1 wait" in (
        caplog.text
    )


def test_older_non_export_files_are_counted_in_the_log(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The run logs every file under the prefix that it does not load."""
    s3_client = _common.StubS3Client(
        [
            _common.s3_object(_FILE_1),
            _common.s3_object(
                "sharkninja_full_export_2026-06-04_sample_10000.csv",
                hours_ago=24 * 150,
            ),
        ]
    )
    with caplog.at_level("INFO", logger="test"):
        _common.materialize(_common.PROD_FEED, s3_client, _rows())
    assert "Not loading 1 older file(s)" in caplog.text


def test_each_feed_has_its_own_pool() -> None:
    """A deployment pool limit can stop overlapping loads of one feed."""
    prod, staging = social_media_posts.ASSETS
    assert prod.op.pool == "kyra_social_media_posts"
    assert staging.op.pool == "kyra_social_media_posts_test"


def _s3(*names: str, hours_ago: float = 1) -> _common.StubS3Client:
    return _common.StubS3Client(
        [_common.s3_object(n, hours_ago=hours_ago) for n in names]
    )


def _in_table(
    name: str, hours_ago: float = 1, rows: int = 100
) -> tuple[str, datetime.datetime, int]:
    """A select_loaded_files row. The time has no zone, as Snowflake's."""
    landed = _common.NOW - datetime.timedelta(hours=hours_ago)
    return name, landed.replace(tzinfo=None), rows


def _rows(**overrides: Any) -> dict[str, Any]:
    """Canned rows. The table has the header's columns. Every file loads."""
    rows: dict[str, Any] = {
        "select_table_columns": [
            ("_FILE_NAME",),
            ("_LOADED_AT",),
            ("POST_ID",),
            ("PLATFORM",),
            ("USERNAME",),
            ("POST_URL",),
        ],
        "select_loaded_files": [],
        "select_copy_results": _common.loaded_results,
    }
    rows.update(overrides)
    return rows


def _columns_by_table(
    columns: dict[str, list[str]],
) -> _common.Rows:
    """select_table_columns rows for whichever table the last call named."""

    def rows(client: _common.StubClient) -> list[tuple]:
        table = client.mappings("select_table_columns")[-1]["table_name"]
        return [(c,) for c in columns.get(table, [])]

    return rows


def _checks(result: dagster.MaterializeResult) -> dict[str, Any]:
    return {str(c.check_name): c for c in result.check_results or []}
