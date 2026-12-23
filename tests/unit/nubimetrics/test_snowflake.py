"""Unit tests for sharkninja.nubimetrics._snowflake.

The domain client: which script each method runs, and the mapping it passes.
"""

import pathlib
import re
import threading
import time
from unittest import mock

import pytest

from sharkninja.nubimetrics import _constants, _snowflake

# Imported by name rather than reached through the module, which would need a
# protected-access pragma.
from sharkninja.nubimetrics._snowflake import _describe_row_counts

# The DDL guard is keyed by run id, so the tests need one to pass in.
_RUN_ID = "test-run-id"


def _sql_dir() -> pathlib.Path:
    """The module's SQL directory, derived from the module's own location.

    Derived rather than read off the client's protected _domain_sql_dir, so the
    tests need no protected-access suppression.
    """
    return pathlib.Path(_snowflake.__file__).parent / "sql"


def _client() -> _snowflake.Client:
    """A client over mocked logger and connection."""
    return _snowflake.Client(mock.MagicMock(), mock.MagicMock())


def _client_with_logger(
    logger: mock.MagicMock, database: str = "TEST_DB"
) -> _snowflake.Client:
    """A client whose logger and database the caller can assert against."""
    connection = mock.MagicMock()
    connection.database = database
    return _snowflake.Client(logger, connection)


def _info_lines(logger: mock.MagicMock) -> str:
    """Every INFO line the client logged, joined."""
    return " ".join(str(call[0][0]) for call in logger.info.call_args_list)


class TestClientWiring:
    """The schema and SQL directory the base class resolves against."""

    def test_schema_name_is_the_module_schema(self) -> None:
        """The client writes to NUBIMETRICS, not the domain name."""
        # Narrow disable, per the repo's accepted exception for
        # protected access in tests; the property is BaseClient's.
        # pylint: disable-next=protected-access
        assert _client()._schema_name == _constants.SCHEMA_NAME

    def test_sql_dir_is_the_module_sql_dir(self) -> None:
        """Domain scripts resolve inside this module."""
        sql_dir = _sql_dir()
        assert sql_dir.name == "sql"
        assert sql_dir.parent.name == "nubimetrics"

    def test_every_domain_script_exists(self) -> None:
        """Each script a method names is actually on disk."""
        sql_dir = _sql_dir()
        for stem in (
            "create_tables",
            "copy_categories_into_table",
            "merge_sales_listings_into_table",
        ):
            assert (sql_dir / f"{stem}.sql").is_file()


class TestCreateTables:
    """The idempotent setup script."""

    @mock.patch.object(_snowflake.Client, "create_and_set_schema")
    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_runs_create_tables_with_both_tables(
        self, mock_execute: mock.MagicMock, _mock_schema: mock.MagicMock
    ) -> None:
        """Both destination tables and the file format are passed through.

        No schema_name in the mapping any more: the schema is created by the
        common helper, which AGENTS.md names as the canonical path.
        """
        _client().create_tables(_RUN_ID)
        stem, mapping = mock_execute.call_args[0]
        assert stem == "create_tables"
        assert "schema_name" not in mapping
        assert mapping["file_format"] == _constants.JSON_FILE_FORMAT
        assert mapping["categories_table"] == _constants.CATEGORIES_TABLE
        assert (
            mapping["sales_listings_table"] == _constants.SALES_LISTINGS_TABLE
        )


class TestCopyCategoriesIntoTable:
    """The append-only entitlement load."""

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_passes_stage_and_file(self, mock_execute: mock.MagicMock) -> None:
        """The staged file path reaches the COPY."""
        mock_execute.return_value = []
        _client().copy_categories_into_table("STAGE", "run/categories.json")
        stem, mapping = mock_execute.call_args[0]
        assert stem == "copy_categories_into_table"
        assert mapping["stage_name"] == "STAGE"
        assert mapping["file_path"] == "run/categories.json"
        assert mapping["categories_table"] == _constants.CATEGORIES_TABLE
        assert mapping["file_format"] == _constants.JSON_FILE_FORMAT


class TestMergeSalesListingsIntoTable:
    """The idempotent listings upsert."""

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_passes_buffer_stage_and_file(
        self, mock_execute: mock.MagicMock
    ) -> None:
        """The load buffer the MERGE stages through is named."""
        mock_execute.return_value = []
        _client().merge_sales_listings_into_table(
            "STAGE", "run/sales_listings.json", "MLA"
        )
        stem, mapping = mock_execute.call_args[0]
        assert stem == "merge_sales_listings_into_table"
        assert mapping["stage_name"] == "STAGE"
        assert mapping["file_path"] == "run/sales_listings.json"
        assert (
            mapping["sales_listings_table"] == _constants.SALES_LISTINGS_TABLE
        )
        # Per market, so a buffer name in a log identifies the market.
        assert mapping[
            "load_buffer_table"
        ] == _constants.sales_listings_load_buffer_table("MLA")
        assert "MLA" in mapping["load_buffer_table"]


class TestLogLoad:
    """Response logging, which must not leak stage credentials."""

    @mock.patch(
        "sharkninja.nubimetrics._snowflake.utils.redact_aws_credentials"
    )
    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_responses_are_redacted_before_logging(
        self, mock_execute: mock.MagicMock, mock_redact: mock.MagicMock
    ) -> None:
        """COPY statements carry credentials, so responses go through redaction."""
        mock_execute.return_value = ["row one"]
        mock_redact.return_value = "redacted"
        _client().copy_categories_into_table("STAGE", "file.json")
        assert mock_redact.called

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_the_summary_names_the_database_and_schema(
        self, mock_execute: mock.MagicMock
    ) -> None:
        """A log without the database cannot distinguish a branch from prod.

        The database comes from the environment, so it is not derivable from
        anything else in the line.
        """
        mock_execute.return_value = [("file.json", "LOADED", 80, 80)]
        logger = mock.MagicMock()
        _client_with_logger(logger).copy_categories_into_table(
            "STAGE", "file.json"
        )
        logged = _info_lines(logger)
        assert "TEST_DB" in logged
        assert _constants.SCHEMA_NAME in logged

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_a_merge_reports_inserted_and_updated(
        self, mock_execute: mock.MagicMock
    ) -> None:
        """The merge script ends with the MERGE, so its counts come last."""
        mock_execute.return_value = [("buffer created",), (1_200, 34)]
        logger = mock.MagicMock()
        _client_with_logger(logger).merge_sales_listings_into_table(
            "STAGE", "file.json", "MLA"
        )
        logged = _info_lines(logger)
        assert "1200 row(s) inserted" in logged
        assert "34 row(s) updated" in logged

    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_a_copy_reports_rows_loaded(
        self, mock_execute: mock.MagicMock
    ) -> None:
        """A COPY result carries rows_loaded in its fourth column."""
        mock_execute.return_value = [("file.json", "LOADED", 80, 80, 1, 0)]
        logger = mock.MagicMock()
        _client_with_logger(logger).copy_categories_into_table(
            "STAGE", "file.json"
        )
        assert "80 row(s) loaded" in _info_lines(logger)


class TestDescribeRowCounts:
    """Row counts must be labelled only when the shape is recognized.

    The connector's row shape is not under our control, so a number in an
    unexpected position must be reported as unrecognized rather than labelled
    as an insert count it is not.
    """

    def test_a_dict_response_keeps_its_own_row_labels(self) -> None:
        """A dict cursor already names its columns."""
        described = _describe_row_counts(
            [{"number of rows inserted": 5, "queryId": "abc"}]
        )
        assert "number of rows inserted=5" in described
        assert "queryId" not in described

    def test_no_responses_says_so(self) -> None:
        """Silence must not read as zero rows."""
        assert "no result rows" in _describe_row_counts([])

    def test_an_unrecognized_shape_is_not_labelled(self) -> None:
        """A bare string carries no counts and must not be presented as one."""
        described = _describe_row_counts(["something else"])
        assert "does not recognize" in described

    def test_a_two_column_non_integer_row_is_not_a_merge(self) -> None:
        """Two columns alone are not enough - the MERGE returns two ints."""
        described = _describe_row_counts([("LOADED", "file.json")])
        assert "does not recognize" in described


class TestSqlContent:
    """Guarantees the AGENTS.md rules make about generated DDL."""

    def _sql(self, stem: str) -> str:
        return (_sql_dir() / f"{stem}.sql").read_text(encoding="utf-8")

    def test_ddl_is_idempotent(self) -> None:
        """CREATE TABLE IF NOT EXISTS, never CREATE OR REPLACE TABLE."""
        sql = self._sql("create_tables")
        assert "CREATE TABLE IF NOT EXISTS" in sql
        assert "CREATE OR REPLACE TABLE" not in sql

    def test_schema_creation_is_left_to_the_common_helper(self) -> None:
        """AGENTS.md names create_and_set_schema as the canonical path.

        Comments are stripped first: the script explains in prose why it does
        not create the schema, and matching that would defeat the check.
        """
        statements = "\n".join(
            line
            for line in self._sql("create_tables").split("\n")
            if not line.strip().startswith("--")
        )
        assert "CREATE SCHEMA" not in statements

    def test_both_tables_carry_loaded_at_not_null(self) -> None:
        """The ingest-audit column every table in this project must have."""
        sql = self._sql("create_tables")
        assert sql.count("_loaded_at TIMESTAMP_TZ NOT NULL") == 2

    def test_loads_abort_rather_than_skip_bad_rows(self) -> None:
        """A skipped row would leave a month incomplete but look successful."""
        for stem in (
            "copy_categories_into_table",
            "merge_sales_listings_into_table",
        ):
            assert "ON_ERROR = 'ABORT_STATEMENT'" in self._sql(stem)

    def test_merge_reads_both_mercadopago_spellings(self) -> None:
        """The payload key and the DTO name disagree on one letter's case."""
        sql = self._sql("merge_sales_listings_into_table")
        assert "acceptsMercadopago" in sql
        assert "acceptsMercadoPago" in sql

    def test_merge_dedupes_its_source(self) -> None:
        """A listing arriving twice must not make the MERGE ambiguous."""
        sql = self._sql("merge_sales_listings_into_table")
        assert "QUALIFY ROW_NUMBER() OVER" in sql

    def test_merge_keys_on_the_documented_grain(self) -> None:
        """All four key columns take part in the match."""
        sql = self._sql("merge_sales_listings_into_table")
        for column in (
            "target.site_id = source.site_id",
            "target.category_id = source.category_id",
            "target.report_month = source.report_month",
            "target.listing_id = source.listing_id",
        ):
            assert column in sql

    def test_raw_payload_is_retained(self) -> None:
        """The audit column that makes a doc error recoverable."""
        assert "json_data VARIANT" in self._sql("create_tables")


class TestPositionalColumnAlignment:
    """The COPY statements match columns to the SELECT by POSITION.

    Reordering one list without the other would load values into the wrong
    columns and fail silently, so the alignment is asserted rather than left
    to review. Reordering is not hypothetical: ST06 forced the boolean
    COALESCE to the end of the list, which meant moving it in four places.
    """

    def _sql(self, stem: str) -> str:
        return (_sql_dir() / f"{stem}.sql").read_text(encoding="utf-8")

    @staticmethod
    def _copy_columns(sql: str, copy_target: str) -> list[str]:
        """The column list of a COPY INTO, in order."""
        match = re.search(
            re.escape(copy_target) + r"\s*\(\s*(.*?)\n\)\nFROM \(",
            sql,
            re.S,
        )
        assert match is not None
        return [
            line.strip().rstrip(",")
            for line in match.group(1).split("\n")
            if line.strip() and not line.strip().startswith("--")
        ]

    @staticmethod
    def _select_aliases(sql: str) -> list[str]:
        """The AS aliases of the COPY's inner SELECT, in order."""
        match = re.search(r"FROM \(\n\s*SELECT\n(.*?)\n\s*FROM @", sql, re.S)
        assert match is not None
        return re.findall(r"\bAS ([a-z_0-9]+),?\s*$", match.group(1), re.M)

    def test_categories_copy_is_aligned(self) -> None:
        """Every column matched position for position."""
        sql = self._sql("copy_categories_into_table")
        columns = self._copy_columns(sql, "COPY INTO {categories_table}")
        assert columns == self._select_aliases(sql)
        # Not a hardcoded count: the point of this test is the alignment, and
        # a literal here just breaks whenever a column is legitimately added.
        assert len(columns) >= 6

    def test_sales_listings_copy_is_aligned(self) -> None:
        """Every typed DTO column, matched position for position."""
        sql = self._sql("merge_sales_listings_into_table")
        columns = self._copy_columns(sql, "COPY INTO {load_buffer_table}")
        assert columns == self._select_aliases(sql)

    def test_merge_insert_matches_its_values_list(self) -> None:
        """The INSERT and VALUES lists of the MERGE agree in order."""
        sql = self._sql("merge_sales_listings_into_table")
        match = re.search(
            r"WHEN NOT MATCHED THEN INSERT \(\n(.*?)\n\)\nVALUES \(\n(.*?)\n\);",
            sql,
            re.S,
        )
        assert match is not None
        columns = [
            line.strip().rstrip(",")
            for line in match.group(1).split("\n")
            if line.strip()
        ]
        values = [
            value.strip().rstrip(",").replace("source.", "")
            for value in match.group(2).split("\n")
            if value.strip()
        ]
        values = [
            "_loaded_at" if value == "CURRENT_TIMESTAMP()" else value
            for value in values
        ]
        assert columns == values

    def test_every_loaded_column_exists_in_the_ddl(self) -> None:
        """A column the COPY names but the table lacks would fail at run time."""
        ddl = self._sql("create_tables")
        table = re.search(
            r"CREATE TABLE IF NOT EXISTS \{sales_listings_table\} \((.*?)\n\);",
            ddl,
            re.S,
        )
        assert table is not None
        declared = set(
            re.findall(r"^\s{4}([a-z_0-9]+) ", table.group(1), re.M)
        )
        loaded = self._copy_columns(
            self._sql("merge_sales_listings_into_table"),
            "COPY INTO {load_buffer_table}",
        )
        assert not [column for column in loaded if column not in declared]

    def test_merge_updates_every_non_key_column(self) -> None:
        """A column left out of UPDATE SET would go stale on a re-pull.

        The open month is re-fetched daily, so a missed column would keep
        whatever the first run of the month happened to see.
        """
        sql = self._sql("merge_sales_listings_into_table")
        loaded = self._copy_columns(sql, "COPY INTO {load_buffer_table}")
        # Split on the UPDATE SET rather than the WHEN, so adding a guard to
        # the matched clause cannot silently make this test vacuous.
        update_clause = sql.split("UPDATE SET")[1].split("WHEN NOT MATCHED")[0]
        key_columns = {
            _constants.SITE_ID_COLUMN,
            _constants.CATEGORY_ID_COLUMN,
            _constants.REPORT_MONTH_COLUMN,
            _constants.LISTING_ID_COLUMN,
        }
        for column in loaded:
            if column in key_columns:
                continue
            assert f"target.{column}" in update_clause, column


class TestDdlRunsOncePerRun:
    """The DDL script must not be issued ten times per run.

    It is called from every Snowflake asset - two per market, five markets -
    and is 29 statements, 25 of them COMMENT ON against the same two tables.
    Snowflake serialises metadata DDL per object, so ten concurrent sessions
    would queue on two tables for no benefit.
    """

    @mock.patch.object(_snowflake.Client, "create_and_set_schema")
    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_the_script_runs_once(
        self, mock_execute: mock.MagicMock, _mock_schema: mock.MagicMock
    ) -> None:
        """Three clients, one execution."""
        for _ in range(3):
            _client().create_tables(_RUN_ID)
        stems = [call[0][0] for call in mock_execute.call_args_list]
        assert stems.count("create_tables") == 1

    @mock.patch.object(_snowflake.Client, "create_and_set_schema")
    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_later_loads_still_work(
        self, mock_execute: mock.MagicMock, _mock_schema: mock.MagicMock
    ) -> None:
        """Skipping the DDL must not skip the load that follows it."""
        mock_execute.return_value = []
        first = _client()
        first.create_tables(_RUN_ID)
        second = _client()
        second.create_tables(_RUN_ID)
        second.copy_categories_into_table("STAGE", "f.json")
        stems = [call[0][0] for call in mock_execute.call_args_list]
        assert stems.count("create_tables") == 1
        assert "copy_categories_into_table" in stems

    @mock.patch.object(_snowflake.Client, "create_and_set_schema")
    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_concurrent_callers_in_one_process_run_it_once(
        self, mock_execute: mock.MagicMock, _mock_schema: mock.MagicMock
    ) -> None:
        """Threads must not both pass the check before either records itself.

        An unsynchronized check-then-add let every thread find the set empty
        and issue the DDL, which is the in-process case the guard exists for.
        A barrier makes them arrive together rather than relying on timing.
        """

        # The script has to take long enough that a second thread reaches the
        # check while the first is still inside. Without that delay every
        # thread completes its check-and-add before the GIL switches, and the
        # test passes even with the lock removed - verified.
        def slow_script(*_args: object, **_kwargs: object) -> list:
            time.sleep(0.05)
            return []

        mock_execute.side_effect = slow_script
        barrier = threading.Barrier(4)

        def call() -> None:
            barrier.wait()
            _client().create_tables(_RUN_ID)

        threads = [threading.Thread(target=call) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        stems = [call_args[0][0] for call_args in mock_execute.call_args_list]
        assert stems.count("create_tables") == 1

    @mock.patch.object(_snowflake.Client, "create_and_set_schema")
    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_a_failed_script_is_not_recorded_as_done(
        self, mock_execute: mock.MagicMock, _mock_schema: mock.MagicMock
    ) -> None:
        """A retry must re-run the DDL, not skip it and fail on a missing table.

        Claiming the run id before executing would have marked it complete even
        when the script raised.
        """
        mock_execute.side_effect = RuntimeError("Snowflake said no")
        with pytest.raises(RuntimeError):
            _client().create_tables(_RUN_ID)

        mock_execute.side_effect = None
        mock_execute.return_value = []
        _client().create_tables(_RUN_ID)
        stems = [call_args[0][0] for call_args in mock_execute.call_args_list]
        assert stems.count("create_tables") == 2

    @mock.patch.object(_snowflake.Client, "create_and_set_schema")
    @mock.patch.object(_snowflake.Client, "execute_domain_script")
    def test_the_guard_is_reset_between_tests(
        self, mock_execute: mock.MagicMock, _mock_schema: mock.MagicMock
    ) -> None:
        """Proves the conftest fixture works; otherwise order would matter."""
        _client().create_tables(_RUN_ID)
        stems = [call[0][0] for call in mock_execute.call_args_list]
        assert stems.count("create_tables") == 1


class TestMergeIsGuardedBySourceFreshness:
    """A late-finishing older run must not overwrite a newer one.

    An unconditional matched update makes completion order decide the table:
    two overlapping runs, or a retry of an earlier one, could land out of order
    and regress the row - including _retrieved_at, which is what a consumer
    reads to judge staleness. frontrow/sql/merge_into_target.sql guards the same
    way.
    """

    @staticmethod
    def _sql() -> str:
        """The merge script as shipped."""
        path = (
            pathlib.Path(_snowflake.__file__).parent
            / "sql"
            / "merge_sales_listings_into_table.sql"
        )
        return path.read_text(encoding="utf-8")

    def test_the_matched_clause_compares_retrieved_at(self) -> None:
        """The guard is present, and on the column that dates the read."""
        sql = self._sql()
        assert (
            "WHEN MATCHED AND source._retrieved_at >= target._retrieved_at"
            in sql
        )

    def test_the_matched_clause_is_not_unconditional(self) -> None:
        """Pins the absence of the bare form, so it cannot come back."""
        assert "WHEN MATCHED THEN" not in self._sql()

    def test_equal_timestamps_still_update(self) -> None:
        """>= not >: re-running one file must remain idempotent.

        A strict > would make the second load of the same staged file a no-op,
        which is harmless for values but would stop _loaded_at advancing and
        make a genuine re-run indistinguishable from a skipped one.
        """
        assert ">= target._retrieved_at" in self._sql()
