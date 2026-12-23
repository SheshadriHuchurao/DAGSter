"""Unit tests for the OpenAI Ads Snowflake client and its SQL scripts.

Rendering the real SQL proves that each method fills every placeholder.
"""

import datetime
import pathlib
import re
from typing import Any
from unittest import mock

import pytest

from sharkninja.openai_ads import _constants, _snowflake

_SQL_DIR = pathlib.Path(_snowflake.__file__).parent / "sql"
_READ_AT = datetime.datetime(2026, 10, 5, 10, 58, tzinfo=datetime.timezone.utc)
_KEY_COLUMNS = ("ad_account_id", "report_date", "ad_id")


def _client() -> _snowflake.Client:
    """A client over a mock connection."""
    return _snowflake.Client(mock.MagicMock(), mock.MagicMock())


def _rendered(mock_execute: mock.MagicMock) -> str:
    """The script the client ran, rendered with the mapping it passed."""
    file_stem, mapping = mock_execute.call_args.args
    template = (_SQL_DIR / f"{file_stem}.sql").read_text(encoding="utf-8")
    return template.format_map(mapping)


class TestCreateTables:
    """Tests for the idempotent DDL."""

    def test_creates_schema_table_and_file_format_if_absent(self) -> None:
        """Every object is created IF NOT EXISTS, with _loaded_at."""
        with mock.patch.object(
            _snowflake.Client, "execute_domain_script"
        ) as mock_execute:
            _client().create_tables("OPENAI_ADS.A_TABLE")

        sql = _rendered(mock_execute)
        assert f"CREATE SCHEMA IF NOT EXISTS {_constants.SCHEMA_NAME};" in sql
        assert "CREATE TABLE IF NOT EXISTS OPENAI_ADS.A_TABLE (" in sql
        assert (
            f"CREATE FILE FORMAT IF NOT EXISTS {_constants.JSON_FILE_FORMAT}"
            in sql
        )
        assert "_loaded_at TIMESTAMP_TZ NOT NULL" in sql
        assert "_retrieved_at TIMESTAMP_TZ NOT NULL" in sql
        assert "VARIANT" not in sql
        assert "CREATE OR REPLACE" not in sql

    def test_merge_writes_every_column_the_table_has(self) -> None:
        """The MERGE column lists match the DDL columns in both directions."""
        ddl = (_SQL_DIR / "create_tables.sql").read_text(encoding="utf-8")
        merge = (_SQL_DIR / "merge_ad_insights.sql").read_text(
            encoding="utf-8"
        )
        table_body = ddl.split("CREATE TABLE IF NOT EXISTS")[1].split(");")[0]
        columns = re.findall(r"^ +([a-z_]+) [A-Z]", table_body, re.MULTILINE)
        loaded = [column for column in columns if column != "_loaded_at"]
        selected = merge.split("USING (")[1].split(") AS source")[0]
        updated = merge.split("UPDATE SET")[1].split("WHEN NOT MATCHED")[0]
        inserted = merge.split("THEN INSERT (")[1].split(") VALUES")[0]
        values = merge.split(") VALUES (")[1]
        aliases = re.findall(r"\bAS ([a-z_]+),?$", selected, re.MULTILINE)
        targets = set(re.findall(r"target\.([a-z_]+)\s+=", updated))

        assert {*_KEY_COLUMNS, "spend", "_retrieved_at"} <= set(columns)
        assert aliases == loaded
        assert targets == set(columns) - set(_KEY_COLUMNS)
        assert re.findall(r"[a-z_]+", inserted) == columns
        assert re.findall(r"source\.([a-z_]+)", values) == loaded


class TestLoadedAdAccountIds:
    """Tests for the accounts whose rows a table holds."""

    def test_returns_each_account_with_rows_in_the_table(self) -> None:
        """The client returns every distinct account id in the table, in order."""
        with mock.patch.object(
            _snowflake.Client,
            "execute_domain_script",
            return_value=[("adacct_1",), ("adacct_2",)],
        ) as mock_execute:
            ids = _client().loaded_ad_account_ids("A_TABLE")

        assert ids == ["adacct_1", "adacct_2"]
        sql = _rendered(mock_execute)
        assert "SELECT DISTINCT ad_account_id" in sql
        assert "FROM A_TABLE" in sql
        assert "ORDER BY ad_account_id" in sql


class TestLatestReportDate:
    """Tests for the per-account watermark."""

    @pytest.mark.parametrize(
        "latest", [datetime.date(2026, 10, 3), None], ids=["loaded", "empty"]
    )
    def test_returns_the_newest_date_or_none(self, latest: Any) -> None:
        """An account with no rows reports None. None means a full load."""
        with mock.patch.object(
            _snowflake.Client,
            "execute_domain_script",
            return_value=[(latest,)],
        ) as mock_execute:
            result = _client().latest_report_date("A_TABLE", "adacct_1")

        assert result == latest
        sql = _rendered(mock_execute)
        assert "FROM A_TABLE" in sql
        assert "WHERE ad_account_id = 'adacct_1'" in sql

    def test_account_id_is_escaped(self) -> None:
        """A quote in the id cannot break out of the SQL literal."""
        with mock.patch.object(
            _snowflake.Client,
            "execute_domain_script",
            return_value=[(None,)],
        ) as mock_execute:
            _client().latest_report_date("A_TABLE", "a'b")

        assert "'a''b'" in _rendered(mock_execute)


class TestCountStagedRows:
    """Tests for the completeness count taken before the MERGE."""

    def test_counts_the_run_file_through_the_json_format(self) -> None:
        """The count reads exactly the file the MERGE will read."""
        with mock.patch.object(
            _snowflake.Client,
            "execute_domain_script",
            return_value=[(62,)],
        ) as mock_execute:
            count = _client().count_staged_rows("A_STAGE", "run-1/f.json.gz")

        assert count == 62
        assert (
            "FROM @A_STAGE/run-1/f.json.gz "
            f"(FILE_FORMAT => '{_constants.JSON_FILE_FORMAT}')"
        ) in _rendered(mock_execute)


class TestMergeAdInsights:
    """Tests for the upsert from the staged file."""

    def test_returns_inserted_and_updated_counts(self) -> None:
        """Snowflake's MERGE result row comes back as integers."""
        with mock.patch.object(
            _snowflake.Client,
            "execute_domain_script",
            return_value=[(5, 30)],
        ):
            counts = _client().merge_ad_insights(
                "A_TABLE", "A_STAGE", "run-1/f.json.gz", _READ_AT
            )

        assert counts == (5, 30)

    def test_reads_only_the_run_file_and_keys_on_account_day_and_ad(
        self,
    ) -> None:
        """The source is the run's file. The match key is the full grain."""
        with mock.patch.object(
            _snowflake.Client,
            "execute_domain_script",
            return_value=[(0, 0)],
        ) as mock_execute:
            _client().merge_ad_insights(
                "A_TABLE", "A_STAGE", "run-1/f.json.gz", _READ_AT
            )

        sql = _rendered(mock_execute)
        assert "MERGE INTO A_TABLE AS target" in sql
        assert (
            "FROM @A_STAGE/run-1/f.json.gz "
            f"(FILE_FORMAT => '{_constants.JSON_FILE_FORMAT}')"
        ) in sql
        for key in _KEY_COLUMNS:
            assert f"target.{key} = source.{key}" in sql
        assert "DELETE" not in sql

    def test_an_older_read_never_overwrites_a_newer_one(self) -> None:
        """Updates are guarded by the read time the run carried."""
        with mock.patch.object(
            _snowflake.Client,
            "execute_domain_script",
            return_value=[(0, 0)],
        ) as mock_execute:
            _client().merge_ad_insights(
                "A_TABLE", "A_STAGE", "run-1/f.json.gz", _READ_AT
            )

        sql = _rendered(mock_execute)
        assert (
            "'2026-10-05T10:58:00+00:00'::TIMESTAMP_TZ AS _retrieved_at" in sql
        )
        assert (
            "WHEN MATCHED AND source._retrieved_at >= target._retrieved_at"
            in sql
        )
