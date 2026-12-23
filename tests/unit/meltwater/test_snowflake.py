"""Unit tests for sharkninja.meltwater._snowflake.

Pins the field mappings handed to each SQL script, so a renamed constant or a
placeholder that no longer matches its script is caught here rather than at
runtime against Snowflake.
"""

# pylint: disable=protected-access

import pathlib
import string
from unittest.mock import MagicMock

from sharkninja.meltwater import _constants, _snowflake


def _client() -> tuple[_snowflake.Client, MagicMock]:
    """A Client with execute_domain_script patched out."""
    client = _snowflake.Client(MagicMock(), MagicMock())
    script = MagicMock(return_value=[])
    # Bound on the instance so the real BaseClient method stays intact.
    setattr(client, "execute_domain_script", script)
    return client, script


def _sql_without_comments(stem: str) -> str:
    """A SQL script's executable text, with comment lines removed.

    Every structural assertion below greps the script, so comments have to go
    first: the scripts explain their own rules in prose, and phrases like
    "never CREATE OR REPLACE TABLE" or the words SELECT and COPY inside a
    comment would otherwise be read as code.
    """
    client, _ = _client()
    sql = (client._domain_sql_dir / f"{stem}.sql").read_text()
    return "\n".join(
        line for line in sql.splitlines() if not line.strip().startswith("--")
    )


# Derived from disk, so a new SQL script joins these tests automatically
# instead of waiting for someone to remember every hard-coded list.
_SCRIPT_STEMS: tuple[str, ...] = tuple(
    sorted(path.stem for path in _client()[0]._domain_sql_dir.glob("*.sql"))
)

# Derived from the module's real tables, so adding a table updates every
# count-based assertion below instead of failing them one by one.
_TABLES = (
    _constants.SEARCHES_TABLE,
    _constants.SEARCH_ANALYTICS_TABLE,
    _constants.SEARCH_ENGAGEMENT_TABLE,
    _constants.SEARCH_TOP_ANALYTICS_TABLE,
)
# SEARCHES has 5 columns; analytics and engagement 7 each; top analytics
# 8, the extra one being analytic_type.
_EXPECTED_COLUMN_COMMENTS = 5 + 7 + 7 + 8


class TestClientWiring:
    """The BaseClient contract is satisfied."""

    def test_schema_name(self) -> None:
        """The client reports the module's schema."""
        client, _ = _client()
        assert client._schema_name == _constants.SCHEMA_NAME

    def test_domain_sql_dir_exists(self) -> None:
        """The SQL directory resolves to a real directory in the module."""
        client, _ = _client()
        sql_dir = client._domain_sql_dir
        assert isinstance(sql_dir, pathlib.Path)
        assert sql_dir.is_dir()
        assert sql_dir.name == "sql"

    def test_scripts_are_discovered(self) -> None:
        """Discovery found scripts; an empty glob would pass every loop below."""
        assert _SCRIPT_STEMS, "no SQL scripts discovered under sql/"
        assert "create_tables" in _SCRIPT_STEMS
        assert len(set(_SCRIPT_STEMS)) == len(_SCRIPT_STEMS)

    def test_every_discovered_script_exists(self) -> None:
        """Each discovered script is a readable file."""
        client, _ = _client()
        for stem in _SCRIPT_STEMS:
            assert (client._domain_sql_dir / f"{stem}.sql").is_file()


class TestCreateTables:
    """create_tables passes every table placeholder the script needs."""

    def test_maps_every_table(self) -> None:
        """Schema, file format, and every table are supplied."""
        client, script = _client()
        client.create_tables()
        stem, mapping = script.call_args[0]
        assert stem == "create_tables"
        assert mapping == {
            "schema_name": _constants.SCHEMA_NAME,
            "file_format": _constants.JSON_FILE_FORMAT,
            "searches_table": _constants.SEARCHES_TABLE,
            "analytics_table": _constants.SEARCH_ANALYTICS_TABLE,
            "engagement_table": _constants.SEARCH_ENGAGEMENT_TABLE,
            "top_analytics_table": _constants.SEARCH_TOP_ANALYTICS_TABLE,
        }


class TestLoadHelpers:
    """Load helpers pass the stage, file path, and table names through."""

    def test_copy_searches_targets_one_file(self) -> None:
        """The searches COPY is scoped to a single staged file."""
        client, script = _client()
        client.copy_searches_into_table("A_STAGE", "run-ts/searches.json")
        stem, mapping = script.call_args[0]
        assert stem == "copy_searches_into_table"
        assert mapping["stage_name"] == "A_STAGE"
        assert mapping["file_path"] == "run-ts/searches.json"
        assert mapping["searches_table"] == _constants.SEARCHES_TABLE

    def test_merge_analytics_targets_one_file(self) -> None:
        """The analytics MERGE is fed from a single staged file."""
        client, script = _client()
        client.merge_analytics_into_table("B_STAGE", "run-ts/analytics.json")
        stem, mapping = script.call_args[0]
        assert stem == "merge_analytics_into_table"
        assert mapping["stage_name"] == "B_STAGE"
        assert mapping["file_path"] == "run-ts/analytics.json"
        assert mapping["analytics_table"] == _constants.SEARCH_ANALYTICS_TABLE
        assert (
            mapping["load_buffer_table"]
            == _constants.SEARCH_ANALYTICS_LOAD_BUFFER_TABLE
        )


class TestSqlScriptContent:
    """Structural assertions on the SQL the module ships."""

    def _sql(self, stem: str) -> str:
        """The executable SQL of a script, with comment lines removed.

        Comments are stripped so that prose explaining a rule (for example
        "never CREATE OR REPLACE TABLE") is not mistaken for a violation of it.
        """
        return _sql_without_comments(stem)

    def test_tables_are_created_idempotently(self) -> None:
        """DDL uses IF NOT EXISTS, never CREATE OR REPLACE TABLE."""
        sql = self._sql("create_tables").upper()
        assert "CREATE OR REPLACE TABLE" not in sql
        assert sql.count("CREATE TABLE IF NOT EXISTS") == len(_TABLES)

    def test_every_table_has_a_loaded_at_column(self) -> None:
        """Both tables carry the mandatory ingest-audit column."""
        sql = self._sql("create_tables").upper()
        assert sql.count("_LOADED_AT TIMESTAMP_TZ NOT NULL") == len(_TABLES)

    def test_no_load_uses_force(self) -> None:
        """Neither load needs FORCE, so neither may risk duplicating rows.

        The analytics load upserts into a freshly created temporary table, and
        the searches load writes a unique path per run, so in both cases
        Snowflake's load history is exactly the behavior we want.
        """
        for stem in ("copy_searches_into_table", "merge_analytics_into_table"):
            assert "FORCE" not in self._sql(stem)

    def test_analytics_load_upserts_on_the_natural_key(self) -> None:
        """The MERGE keys on (search_id, country_scope, report_date)."""
        sql = self._sql("merge_analytics_into_table")
        assert "MERGE INTO" in sql
        for column in ("search_id", "country_scope", "report_date"):
            assert f"target.{column} = source.{column}" in sql

    def test_no_delete_statement_ships(self) -> None:
        """A delete would reopen the window where a partition reads empty."""
        client, _ = _client()
        for path in client._domain_sql_dir.glob("*.sql"):
            assert "DELETE FROM" not in _sql_without_comments(path.stem)

    def test_loads_abort_on_error(self) -> None:
        """A skipped bad row would drop data with no visible failure."""
        for stem in ("copy_searches_into_table", "merge_analytics_into_table"):
            assert "ON_ERROR = 'ABORT_STATEMENT'" in self._sql(stem)

    def test_no_database_is_hardcoded(self) -> None:
        """The database comes from the connection, never from the SQL."""
        client, _ = _client()
        for path in client._domain_sql_dir.glob("*.sql"):
            assert "sn_dev" not in path.read_text().lower()


class TestTableComments:
    """Both tables and every column carry a Snowflake COMMENT.

    These surface in INFORMATION_SCHEMA and BI tools, so they are the only
    documentation a downstream analyst is guaranteed to see.
    """

    def _sql(self) -> str:
        return _sql_without_comments("create_tables")

    def test_every_table_is_commented(self) -> None:
        """A COMMENT ON TABLE exists for each table."""
        assert self._sql().count("COMMENT ON TABLE") == len(_TABLES)

    def test_every_column_is_commented(self) -> None:
        """5 columns on SEARCHES, 7 on SEARCH_ANALYTICS."""
        assert (
            self._sql().count("COMMENT ON COLUMN") == _EXPECTED_COLUMN_COMMENTS
        )

    def test_table_comments_state_the_grain(self) -> None:
        """Grain is the first thing a consumer needs, so it must be stated."""
        sql = self._sql()
        assert sql.count("Grain:") == len(_TABLES)
        assert "(search_id, _retrieved_at)" in sql
        assert "(search_id, country_scope, report_date)" in sql

    def test_comments_use_comment_on_not_inline(self) -> None:
        """Inline COMMENT = would never reach an already-created table.

        The CREATEs are IF NOT EXISTS, so an inline clause applies only on
        first creation and later edits would silently do nothing.
        """
        assert "COMMENT =" not in self._sql()

    def test_country_scope_caveat_is_documented_in_snowflake(self) -> None:
        """The market rows not summing to ALL is the easiest thing to get wrong."""
        assert "do not sum to the ALL row" in self._sql()


class TestCopyColumnAlignment:
    """The COPY target columns and SELECT projection must stay in lockstep.

    Snowflake matches ``COPY INTO t (cols) FROM (SELECT ...)`` POSITIONALLY,
    not by name or alias. Reordering one list without the other silently loads
    every value into the wrong column, and the types here overlap enough
    (VARIANT accepts almost anything) that it would not necessarily fail. An
    autoformatter has already attempted exactly this reordering once, so this
    guard is deliberate.
    """

    def _columns(self, stem: str) -> tuple[list[str], list[str]]:
        """The COPY target column names and the SELECT aliases, in order."""
        sql = _sql_without_comments(stem)
        target_block = sql.split("COPY INTO", 1)[1].split(")", 1)[0]
        targets = [
            line.strip().rstrip(",")
            for line in target_block.split("(", 1)[1].splitlines()
            if line.strip()
        ]
        select_block = sql.split("SELECT", 1)[1].split("FROM @", 1)[0]
        aliases = [
            line.strip().rstrip(",").split(" AS ")[-1]
            for line in select_block.splitlines()
            if " AS " in line
        ]
        return targets, aliases

    def test_analytics_copy_columns_align(self) -> None:
        """Analytics target columns match the projection position for position."""
        targets, aliases = self._columns("merge_analytics_into_table")
        assert targets == aliases
        assert targets == [
            "search_id",
            "search_name",
            "country_scope",
            "report_date",
            "_retrieved_at",
            "json_data",
            "_loaded_at",
        ]

    def test_searches_copy_columns_align(self) -> None:
        """Searches target columns match the projection position for position."""
        targets, aliases = self._columns("copy_searches_into_table")
        assert targets == aliases
        assert targets == [
            "search_id",
            "search_name",
            "_retrieved_at",
            "json_data",
            "_loaded_at",
        ]

    def test_every_projected_column_is_aliased(self) -> None:
        """An unaliased projection would slip past the alignment check above."""
        for stem in (
            "copy_searches_into_table",
            "merge_analytics_into_table",
        ):
            sql = _sql_without_comments(stem)
            select_block = sql.split("SELECT", 1)[1].split("FROM @", 1)[0]
            projections = [
                line for line in select_block.splitlines() if line.strip()
            ]
            assert projections
            for line in projections:
                assert " AS " in line, f"{stem}: unaliased projection {line!r}"


class TestSqlPlaceholderContract:
    """Every {placeholder} a script uses must be supplied by its caller.

    A missing key surfaces as a KeyError from str.format_map deep inside
    BaseClient at runtime against Snowflake, which is an expensive place to
    discover a typo.
    """

    def _placeholders(self, stem: str) -> set[str]:
        """The {placeholder} names a script references."""
        sql = _sql_without_comments(stem)
        return {
            name for _, name, _, _ in string.Formatter().parse(sql) if name
        }

    def _mapping_for(self, stem: str) -> dict[str, str]:
        """The field mapping the client hands that script."""
        client, script = _client()
        if stem == "create_tables":
            client.create_tables()
        elif stem == "copy_searches_into_table":
            client.copy_searches_into_table("A_STAGE", "run-ts/f.json")
        elif stem == "merge_engagement_into_table":
            client.merge_engagement_into_table("A_STAGE", "run-ts/f.json")
        elif stem == "merge_top_analytics_into_table":
            client.merge_top_analytics_into_table("A_STAGE", "run-ts/f.json")
        elif stem == "merge_analytics_into_table":
            client.merge_analytics_into_table("A_STAGE", "run-ts/f.json")
        else:
            # Never fall back to another script's mapping: that would check the
            # new script's placeholders against the wrong caller and could pass.
            raise AssertionError(
                f"{stem}.sql has no invoker in _mapping_for - add one so its "
                f"placeholder contract is checked against its own caller"
            )
        return dict(script.call_args[0][1])

    def test_every_script_renders_without_a_key_error(self) -> None:
        """Each script formats cleanly with its caller's mapping."""
        for stem in _SCRIPT_STEMS:
            rendered = _sql_without_comments(stem).format_map(
                self._mapping_for(stem)
            )
            assert "{" not in rendered, f"{stem} left an unfilled placeholder"

    def test_load_buffer_is_temporary_not_persistent(self) -> None:
        """CREATE OR REPLACE is only acceptable on a session-scoped table."""
        sql = _sql_without_comments("merge_analytics_into_table").upper()
        assert "CREATE OR REPLACE TEMPORARY TABLE" in sql
        assert sql.count("CREATE OR REPLACE") == 1
