"""Unit tests for the Bazaarvoice Snowflake client and its SQL scripts."""

import datetime
import io
import logging
import pathlib
from typing import Any, Iterator
from unittest import mock

import pytest

from sharkninja.bazaarvoice import _constants, _snowflake
from sharkninja.common import snowflake as sn_snowflake

_REGION = _constants.REGIONS[2]
_CHECKED_BEFORE = datetime.datetime(
    2026, 11, 19, 10, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=-5))
)


class TestCreateTables:
    """Tests for the table set-up that every run performs."""

    def test_adds_the_removed_at_column_after_the_create(self) -> None:
        """The ALTER adds the column to an older table and to a new table."""
        client, connection = _client()

        client.create_tables(_REGION)

        assert "CREATE TABLE IF NOT EXISTS" in connection.scripts[0]
        assert (
            connection.scripts[1]
            .strip()
            .endswith(
                f"ALTER TABLE {_REGION.table} ADD COLUMN IF NOT EXISTS "
                "removed_at TIMESTAMP_TZ;"
            )
        )

    def test_the_new_column_is_nullable_with_no_default(self) -> None:
        """A NULL column needs no rewrite of the rows already loaded."""
        sql = _sql("add_removed_at_column")

        assert "DEFAULT" not in sql
        assert "NOT NULL" not in sql


class TestRenderedScripts:
    """Tests that every script renders with all of its fields filled."""

    def test_no_placeholder_is_left_unfilled(self) -> None:
        """A missing field would reach Snowflake as literal braces."""
        client, connection = _client(
            [[[(0, 0)]], [[("created",)], [(0,)]], [[(0,)]]]
        )
        with mock.patch.object(
            _snowflake.Client,
            "_get_aws_credentials",
            return_value=("key", "secret"),
        ):
            client.merge_into_table(_REGION, "run-1")
            client.stage_removed_reviews(_REGION, "run-1", _CHECKED_BEFORE)
            client.flag_removed_reviews(_REGION)
            client.copy_into_landing_table(_REGION, "2026-11-19", "run-1")
            client.clear_landing_table(_REGION, "run-1")
            client.create_tables(_REGION)

        for script in connection.scripts:
            body = "\n".join(
                line
                for line in script.splitlines()
                if not line.startswith("--")
            )
            assert "{" not in body and "}" not in body


class TestCopyIntoLandingTable:
    """Tests for the row count that the COPY reports."""

    def test_sums_rows_loaded_over_every_file(self) -> None:
        """Each staged file reports its own rows_loaded."""
        client, _ = _client(
            [
                [
                    [
                        ("s3://a/1.json", "LOADED", 5000, 5000, 1, 0),
                        ("s3://a/2.json", "LOADED", 120, 120, 1, 0),
                    ]
                ]
            ]
        )
        with mock.patch.object(
            _snowflake.Client,
            "_get_aws_credentials",
            return_value=("key", "secret"),
        ):
            loaded = client.copy_into_landing_table(_REGION, "d", "run-1")

        assert loaded == 5120

    def test_no_file_means_zero_rows(self) -> None:
        """A COPY with nothing staged returns only a status message."""
        client, _ = _client([[[("Copy executed with 0 files processed.",)]]])
        with mock.patch.object(
            _snowflake.Client,
            "_get_aws_credentials",
            return_value=("key", "secret"),
        ):
            loaded = client.copy_into_landing_table(_REGION, "d", "run-1")

        assert loaded == 0


class TestMergeIntoTable:
    """Tests for the counts that the MERGE reports."""

    def test_returns_inserted_and_updated(self) -> None:
        """The MERGE result row holds the inserted then updated counts."""
        client, _ = _client([[[(7, 3)]]])

        assert client.merge_into_table(_REGION, "run-1") == (7, 3)

    def test_reads_dict_rows_by_position(self) -> None:
        """A dict cursor returns the same counts in the same order."""
        client, _ = _client(
            [[[{"inserted": 2, "updated": 1}]]]  # type: ignore[list-item]
        )

        assert client.merge_into_table(_REGION, "run-1") == (2, 1)

    def test_no_result_row_raises(self) -> None:
        """A MERGE without a result row is an error, not zero counts."""
        client, _ = _client([[[]]])

        with pytest.raises(RuntimeError, match="merge_into_table"):
            client.merge_into_table(_REGION, "run-1")


class TestSelectPageReviewCounts:
    """Tests for the per-page counts read through the spool."""

    def test_maps_each_page_to_its_count(self) -> None:
        """The client reads every batch into one mapping."""
        client, _ = _client()
        spooled = sn_snowflake.SpooledRows(
            row_count=3,
            batch_count=2,
            batches=iter([[("AE1051C", 448), ("HD430", 2257)], [("X", 1)]]),
        )
        with mock.patch.object(
            _snowflake.Client, "stream_domain_query", return_value=spooled
        ) as mock_stream:
            counts = client.select_page_review_counts(_REGION)

        assert counts == {"AE1051C": 448, "HD430": 2257, "X": 1}
        assert mock_stream.call_args.args == (
            "select_page_review_counts",
            {"table_name": _REGION.table},
        )
        assert (
            mock_stream.call_args.kwargs["batch_size"]
            == _constants.PAGE_COUNT_BATCH_SIZE
        )


class TestStageAndFlagRemovedReviews:
    """Tests for the two steps that flag rows removed from a page."""

    def test_stage_returns_the_count_from_the_last_statement(self) -> None:
        """The count comes after the CREATE statement's status row."""
        client, _ = _client([[[("created",)], [(42,)]]])

        count = client.stage_removed_reviews(_REGION, "run-1", _CHECKED_BEFORE)

        assert count == 42

    def test_stage_renders_the_cut_off_in_utc(self) -> None:
        """Snowflake compares the cut-off as an exact UTC instant."""
        client, connection = _client([[[("created",)], [(0,)]]])

        client.stage_removed_reviews(_REGION, "run-1", _CHECKED_BEFORE)

        assert "'2026-11-19T15:00:00+00:00'::TIMESTAMP_TZ" in (
            connection.scripts[0]
        )
        assert _REGION.removed_table in connection.scripts[0]

    def test_stage_rejects_a_naive_cut_off(self) -> None:
        """A naive time would compare in the session's time zone."""
        client, _ = _client()

        with pytest.raises(ValueError, match="timezone-aware"):
            client.stage_removed_reviews(
                _REGION, "run-1", datetime.datetime(2026, 11, 19)
            )

    def test_stage_escapes_the_run_id(self) -> None:
        """The client escapes a quote in the run id, so the literal stays one value."""
        client, connection = _client([[[("created",)], [(0,)]]])

        client.stage_removed_reviews(_REGION, "a'b", _CHECKED_BEFORE)

        assert "_run_id = 'a''b'" in connection.scripts[0]

    def test_flag_returns_the_rows_updated(self) -> None:
        """The UPDATE result row holds the number of rows flagged."""
        client, connection = _client([[[(5, 0)]]])

        assert client.flag_removed_reviews(_REGION) == 5
        assert f"FROM {_REGION.removed_table} AS removed" in (
            connection.scripts[0]
        )


class TestSelectCurrentTime:
    """Tests for the cut-off that the removal check reads from Snowflake."""

    def test_returns_the_snowflake_clock(self) -> None:
        """The cut-off and _loaded_at come from the same clock."""
        client, connection = _client([[[(_CHECKED_BEFORE,)]]])

        assert client.select_current_time() == _CHECKED_BEFORE
        assert "CURRENT_TIMESTAMP()::TIMESTAMP_TZ" in connection.scripts[0]

    def test_a_value_that_is_not_a_time_raises(self) -> None:
        """A wrong cut-off would judge rows that another run loaded."""
        client, _ = _client([[[("not a time",)]]])

        with pytest.raises(RuntimeError, match="current time"):
            client.select_current_time()


class TestReconcileSql:
    """Tests on the SQL text that selects the rows to flag."""

    def test_marker_key_matches_the_constant(self) -> None:
        """The API writes the marker keys that the SQL reads."""
        sql = _sql("stage_removed_reviews")

        assert f"review:{_constants.RECONCILED_PRODUCT_KEY}" in sql
        assert f"review:{_constants.ABSENT_PRODUCT_KEY}::BOOLEAN" in sql

    def test_only_this_run_and_its_checked_pages_are_judged(self) -> None:
        """The SQL checks only the pages that this run pulled in full."""
        sql = _sql("stage_removed_reviews")

        assert sql.count("_run_id = '{run_id}'") == 2
        assert "INNER JOIN checked_pages" in sql
        assert "UPPER(target.reference_sku) = checked_pages.page_id" in sql

    def test_presence_is_matched_on_the_full_grain(self) -> None:
        """A row stays only if the pull returned the same triple."""
        sql = _sql("stage_removed_reviews")

        assert "target.review_id = fetched.review_id" in sql
        assert "AND target.product_id = fetched.product_id" in sql
        assert "AND target.reference_sku = fetched.reference_sku" in sql
        assert "fetched.review_id IS NULL" in sql

    def test_rows_loaded_during_the_pull_are_not_judged(self) -> None:
        """Another run may load a row after this pull began."""
        sql = _sql("stage_removed_reviews")

        assert "target._loaded_at < '{checked_before}'::TIMESTAMP_TZ" in sql
        assert "target.removed_at IS NULL" in sql

    def test_staged_rows_carry_a_tz_load_time(self) -> None:
        """Every table has a _loaded_at of type TIMESTAMP_TZ."""
        assert "CURRENT_TIMESTAMP()::TIMESTAMP_TZ AS _loaded_at" in _sql(
            "stage_removed_reviews"
        )

    def test_staged_rows_are_session_scoped(self) -> None:
        """Concurrent runs never read each other's list. Each call starts
        a new list."""
        sql = _sql("stage_removed_reviews")

        assert "CREATE TEMPORARY TABLE IF NOT EXISTS" in sql
        assert "TRUNCATE TABLE {removed_table_name};" in sql
        assert "_loaded_at TIMESTAMP_TZ NOT NULL" in sql

    def test_staged_rows_keep_the_page_id_of_the_catalog(self) -> None:
        """The API check of a row uses the page id that the marker holds."""
        assert "checked_pages.page_key" in _sql("stage_removed_reviews")

    def test_flag_never_reflags_a_removed_row(self) -> None:
        """The flag keeps the first removal time of a row."""
        sql = _sql("flag_removed_reviews")

        assert "SET removed_at = CURRENT_TIMESTAMP()" in sql
        assert "AND target.removed_at IS NULL" in sql

    def test_flag_keeps_the_load_time(self) -> None:
        """A newer _loaded_at would make dbt prefer a flagged copy."""
        sql = _sql("flag_removed_reviews")

        assert "_loaded_at = CURRENT_TIMESTAMP()" not in sql

    def test_null_keys_are_cast_before_the_check(self) -> None:
        """A JSON null passes IS NOT NULL on a VARIANT path. A cast does not."""
        for name in ("stage_removed_reviews", "merge_into_table"):
            sql = _sql(name)
            for key in ("Id", "ProductId", "_ReferenceProductId"):
                assert f"review:{key}::VARCHAR IS NOT NULL" in sql, (name, key)

    def test_one_marker_row_per_page(self) -> None:
        """Two spellings of one page cannot list a target row twice."""
        assert "GROUP BY page_id" in _sql("stage_removed_reviews")

    def test_flag_skips_a_row_loaded_again_after_the_list(self) -> None:
        """The flag needs the load time that the list saw. A row that another
        run merged after the list has a new load time."""
        assert "target._loaded_at AS target_loaded_at" in _sql(
            "stage_removed_reviews"
        )
        assert "AND target._loaded_at = removed.target_loaded_at" in _sql(
            "flag_removed_reviews"
        )

    def test_counts_rows_that_are_not_removed(self) -> None:
        """Duplicates count, so a page with an extra row mismatches."""
        sql = _sql("select_page_review_counts")

        assert "COUNT(*) AS review_count" in sql
        assert "WHERE removed_at IS NULL" in sql
        assert "UPPER(reference_sku) AS page_id" in sql


class TestMergeUnflag:
    """Tests that the MERGE clears the flag of every fetched row."""

    def test_newer_payload_clears_the_flag(self) -> None:
        """The payload update also marks the row as on the page."""
        sql = _sql("merge_into_table")
        newer_clause = sql.split("WHEN MATCHED AND target.removed_at")[0]

        assert "target.removed_at = NULL" in newer_clause

    def test_unchanged_payload_still_clears_the_flag(self) -> None:
        """A review that reappears with the same date is on the page."""
        sql = _sql("merge_into_table")
        unflag_clause = sql.split(
            "WHEN MATCHED AND target.removed_at IS NOT NULL THEN"
        )[1].split("WHEN NOT MATCHED")[0]

        assert "target.removed_at = NULL" in unflag_clause
        assert "target.review" not in unflag_clause

    def test_payload_guard_comes_first(self) -> None:
        """Snowflake runs the first matching clause only."""
        sql = _sql("merge_into_table")

        assert sql.index(
            "source.last_modification_time > target.last_modification_time"
        ) < sql.index("WHEN MATCHED AND target.removed_at IS NOT NULL")


class TestRemovedTableName:
    """Tests for the session table name."""

    def test_each_region_has_its_own_name(self) -> None:
        """Regions never share a list of rows to flag."""
        names = {region.removed_table for region in _constants.REGIONS}

        assert len(names) == len(_constants.REGIONS)

    def test_name_has_no_banned_token(self) -> None:
        """Object names carry no test or placeholder words."""
        for region in _constants.REGIONS:
            lowered = region.removed_table.lower()
            for token in ("test", "tmp", "temp", "dummy", "_old", "_v2"):
                assert token not in lowered


def test_logger_is_never_given_a_secret() -> None:
    """The rendered COPY keeps the AWS secret out of the debug log."""
    logger = mock.MagicMock()
    connection = _FakeConnection([[[("none",)]]])
    client = _snowflake.Client(logger, connection)  # type: ignore[arg-type]
    with mock.patch.object(
        _snowflake.Client,
        "_get_aws_credentials",
        return_value=("AKIAKEY", "VERYSECRET"),
    ):
        client.copy_into_landing_table(_REGION, "d", "run-1")

    logged = " ".join(str(call) for call in logger.debug.call_args_list)
    assert "VERYSECRET" not in logged


class _FakeConnection:
    """Records each rendered script. It answers with queued result rows."""

    def __init__(self, results: list[list[list[tuple[Any, ...]]]]) -> None:
        self._results = list(results)
        self.scripts: list[str] = []

    def execute_stream(
        self, stream: io.StringIO
    ) -> Iterator[list[tuple[Any, ...]]]:
        """The queued cursors for the next script, as lists of rows."""
        self.scripts.append(stream.read())
        cursors = self._results.pop(0) if self._results else [[]]
        return iter(cursors)


def _client(
    results: list[list[list[tuple[Any, ...]]]] | None = None,
) -> tuple[_snowflake.Client, _FakeConnection]:
    connection = _FakeConnection(results or [])
    client = _snowflake.Client(
        logging.getLogger("test"), connection  # type: ignore[arg-type]
    )
    return client, connection


def _sql(name: str) -> str:
    return (
        pathlib.Path(_snowflake.__file__).parent / "sql" / f"{name}.sql"
    ).read_text(encoding="utf-8")
