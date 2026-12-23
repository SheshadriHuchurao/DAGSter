"""Tests for the SQL the Kyra social posts ingestion renders."""

import logging
import re
from unittest import mock

from sharkninja.kyra import _snowflake
from tests.unit.kyra import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_the_table_is_idempotent_and_carries_loaded_at() -> None:
    """AGENTS.md: CREATE TABLE IF NOT EXISTS and _loaded_at TIMESTAMP_TZ."""
    sql = _flat(_common.render("create_table", {"table_name": "T"}))
    assert "CREATE TABLE IF NOT EXISTS" in sql
    assert "_LOADED_AT TIMESTAMP_TZ NOT NULL" in sql


def test_new_columns_are_added_never_replaced() -> None:
    """ADD COLUMN IF NOT EXISTS is safe to repeat."""
    sql = _flat(
        _common.render("add_column", {"table_name": "T", "column_name": '"C"'})
    )
    assert sql.strip() == 'ALTER TABLE T ADD COLUMN IF NOT EXISTS "C" VARCHAR;'


def test_file_format_keeps_the_proven_csv_options() -> None:
    """The options already proven on every Kyra export."""
    sql = _flat(
        _common.render("create_file_format", {"file_format_name": "F"})
    )
    for option in [
        "CREATE OR REPLACE FILE FORMAT F",
        "PARSE_HEADER = TRUE",
        "NULL_IF = ('', 'NULL')",
        "ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE",
    ]:
        assert option in sql


def test_the_load_is_one_copy_statement() -> None:
    """One statement commits whole, so a stopped run never keeps half a batch."""
    sql = _load_files()
    assert sql.startswith("COPY INTO T ")
    assert sql.count(";") == 1


def test_copy_loads_only_the_listed_files_and_skips_a_bad_one_whole() -> None:
    """SKIP_FILE: a half-loaded snapshot would cause wrong soft-deletes."""
    sql = _load_files()
    assert "FILES = ('A.CSV', 'B.CSV')" in sql
    assert "ON_ERROR = SKIP_FILE" in sql
    assert "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE" in sql
    assert "FORCE" not in sql


def test_copy_records_the_file_and_load_time_on_every_row() -> None:
    """dbt picks the newest snapshot by _file_name."""
    sql = _load_files()
    assert "_FILE_NAME = METADATA$FILENAME" in sql
    assert "_FILE_LAST_MODIFIED = METADATA$FILE_LAST_MODIFIED" in sql
    assert "_LOADED_AT = METADATA$START_SCAN_TIME" in sql


def test_old_files_are_not_skipped_as_uncertain() -> None:
    """Past 64 days Snowflake would skip a never-loaded file by default."""
    assert "LOAD_UNCERTAIN_FILES = TRUE" in _load_files()


def test_loaded_files_come_from_the_table_by_file_name() -> None:
    """SPLIT_PART keeps only the name, so it matches the S3 listing."""
    sql = _flat(_common.render("select_loaded_files", {"table_name": "T"}))
    assert "SPLIT_PART(_FILE_NAME, '/', -1) AS FILE_NAME" in sql
    assert "COUNT(*) AS ROW_COUNT" in sql
    assert "FROM T GROUP BY _FILE_NAME;" in sql


def test_copy_results_read_the_copy_just_run_one_row_per_file() -> None:
    """COPY's result is a row per file or one "0 files processed" row."""
    sql = _flat(_common.render("select_copy_results", {}))
    assert "OBJECT_CONSTRUCT(*)" in sql
    assert "RESULT_SCAN(LAST_QUERY_ID())" in sql
    assert "WHERE COPY_RESULT.FILE_NAME IS NOT NULL" in sql


def test_the_client_runs_module_sql_in_the_feed_schema() -> None:
    """Each feed's client works in its own schema with this module's SQL."""
    connection = mock.Mock()
    connection.execute_stream.return_value = [[("a.csv", None, 5)]]
    client = _snowflake.KyraSnowflakeClient(
        logger=logging.getLogger("test"),
        connection=connection,
        schema="KYRA_TEST",
    )
    rows = client.execute_domain_script(
        "select_loaded_files", {"table_name": "SOCIAL_MEDIA_POSTS_TEST"}
    )
    assert client._schema_name == "KYRA_TEST"
    assert rows == [("a.csv", None, 5)]
    sql = connection.execute_stream.call_args.args[0].getvalue()
    assert "FROM SOCIAL_MEDIA_POSTS_TEST" in sql


def _flat(sql: str) -> str:
    """The script without comments, on one line, upper-cased."""
    lines = [
        line for line in sql.splitlines() if not line.strip().startswith("--")
    ]
    return re.sub(r"\s+", " ", " ".join(lines)).upper().strip()


def _load_files() -> str:
    return _flat(
        _common.render(
            "load_files",
            {
                "table_name": "T",
                "stage_name": "S",
                "file_format_name": "F",
                "file_list": "'a.csv', 'b.csv'",
            },
        )
    )
