"""Unit tests for sharkninja.scintilla._snowflake: the scripts and the results."""

import io
from typing import Any, Optional
from unittest import mock

import pytest
from snowflake.connector import errors as snowflake_errors

from sharkninja.scintilla import _constants, _schema, _snowflake

_TABLE = _constants.SharedTable("table", "SALES")
_DAILY = _constants.SharedTable("table", "SALES", replace_by="bus_dt")
_BUS_DT = ("BUS_DT", "DATE", None, None)
_QTY = ("QTY", "NUMBER", 18, 2)
_COLUMNS = (
    _schema.Column("bus_dt", "date"),
    _schema.Column("qty", "decimal(18,2)"),
)


class TestCreateTable:
    """The table setup and the column sync."""

    def test_new_table_gets_typed_and_pipeline_columns(self) -> None:
        """Schema, then the table with every column, then the column list."""
        existing = [_BUS_DT, _QTY, _col("RAW_DATA", "VARIANT")]
        client, connection, _ = _client([[], [], existing])
        changes = client.create_table(_TABLE, _COLUMNS)

        scripts = _scripts(connection)
        assert len(scripts) == 3
        schema_sql, table_sql, columns_sql = scripts[0], scripts[1], scripts[2]
        assert "CREATE SCHEMA IF NOT EXISTS SCINTILLA" in schema_sql
        assert "CREATE TABLE IF NOT EXISTS SCINTILLA.SALES" in table_sql
        assert '"BUS_DT" DATE,\n    "QTY" NUMBER(18,2),' in table_sql
        assert "raw_data VARIANT" in table_sql
        assert "_loaded_at TIMESTAMP_TZ NOT NULL" in table_sql
        assert "table_schema = 'SCINTILLA'" in columns_sql
        assert "table_name = 'SALES'" in columns_sql
        assert changes == _snowflake.SchemaChanges()

    def test_new_walmart_column_is_added_and_reported(self) -> None:
        """A column the table lacks gets an ALTER TABLE."""
        client, connection, logger = _client([[], [], [_BUS_DT]])
        changes = client.create_table(_TABLE, _COLUMNS)

        add_sql = _scripts(connection)[3]
        assert add_sql.strip() == (
            "ALTER TABLE SCINTILLA.SALES ADD COLUMN IF NOT EXISTS "
            '"QTY" NUMBER(18,2);'
        )
        assert changes.added == ("qty",)
        assert "Added column(s) qty" in logger.warning.call_args.args[0]

    def test_vanished_column_is_reported_and_kept(self) -> None:
        """The load drops no column. The old column keeps its data."""
        existing = [_BUS_DT, _QTY, _col("OLD_COL", "TEXT")]
        client, connection, _ = _client([[], [], existing])
        changes = client.create_table(_TABLE, _COLUMNS)
        assert changes == _snowflake.SchemaChanges((), ("old_col",))
        assert not any("DROP" in sql for sql in _scripts(connection))

    def test_bigger_numbers_widen_the_column(self) -> None:
        """More digits at the same scale run ALTER COLUMN, then load."""
        narrow = _col("QTY", "NUMBER", 10, 2)
        client, connection, logger = _client([[], [], [_BUS_DT, narrow]])
        client.create_table(_TABLE, _COLUMNS)
        alter = _scripts(connection)[3]
        assert 'ALTER COLUMN "QTY"\nSET DATA TYPE NUMBER(18,2);' in alter
        assert "Widened" in logger.warning.call_args.args[0]

    def test_a_type_conflict_stops_before_any_change(self) -> None:
        """A change that could round values stops before any ALTER."""
        wider = _col("QTY", "NUMBER", 18, 4)
        client, connection, _ = _client([[], [], [_BUS_DT, wider]])
        with pytest.raises(ValueError, match="is NUMBER.18,4.") as error:
            client.create_table(_TABLE, _COLUMNS)
        assert "Nothing was deleted or loaded" in str(error.value)
        assert len(_scripts(connection)) == 3

    def test_clashing_column_name_stops_before_any_sql(self) -> None:
        """The load refuses a Walmart column with a pipeline column name."""
        client, connection, _ = _client([])
        with pytest.raises(ValueError, match="raw_data"):
            client.create_table(
                _TABLE, (_schema.Column("raw_data", "string"),)
            )
        connection.execute_stream.assert_not_called()


class TestWithoutRaw:
    """A table without the RAW_DATA column."""

    _NO_RAW = _constants.SharedTable("table", "SALES", keep_raw=False)

    def test_table_has_no_raw_column(self) -> None:
        """CREATE TABLE lists Walmart's columns and the tracking ones only."""
        client, connection, _ = _client([[], [], []])
        client.create_table(self._NO_RAW, _COLUMNS)
        table_sql = _scripts(connection)[1]
        assert "raw_data" not in table_sql
        assert '"QTY" NUMBER(18,2),\n    _table_version NUMBER' in table_sql

    def test_load_has_no_raw_column(self) -> None:
        """The COPY neither names nor selects the raw row."""
        client, connection, _ = _client([])
        client.replace(
            self._NO_RAW, _snowflake.StagedLoad("run-1", 3, _COLUMNS)
        )
        sql = _scripts(connection)[3]
        assert "raw_data" not in sql
        assert '"BUS_DT", "QTY", _table_version' in sql


class TestTableColumns:
    """Listing the table's columns."""

    @pytest.mark.parametrize(
        ("rows", "expected"),
        [
            ([("bus_dt", "DATE", None, None), _QTY], {"BUS_DT", "QTY"}),
            ([], set()),
        ],
    )
    def test_names_are_upper_case(
        self, rows: list[tuple[Any, ...]], expected: set[str]
    ) -> None:
        """Names are upper case. No rows means that there is no table."""
        client, _, _ = _client([rows])
        assert client.table_columns(_TABLE) == expected


class TestLoadedVersion:
    """Reading and recording the last loaded table version."""

    def test_reads_the_greater_of_rows_and_record(self) -> None:
        """The versions table exists first. The select reads both sources."""
        client, connection, _ = _client([[], [(41,)]])
        assert client.last_loaded_version(_DAILY) == 41
        scripts = _scripts(connection)
        create, select = scripts[0], scripts[1]
        assert "CREATE TABLE IF NOT EXISTS SCINTILLA.LOADED_VERSIONS" in create
        assert "_loaded_at TIMESTAMP_TZ NOT NULL" in create
        assert "GREATEST(" in select and "FROM SCINTILLA.SALES" in select
        assert "v.table_name = 'SALES'" in select

    @pytest.mark.parametrize("rows", [[(None,)], []])
    def test_empty_table_is_none(self, rows: list[tuple[Any, ...]]) -> None:
        """MAX over no rows is NULL.

        The client treats a missing result row the same way.
        """
        client, _, _ = _client([[], rows])
        assert client.last_loaded_version(_DAILY) is None

    def test_records_the_version(self) -> None:
        """One MERGE keeps one row for each table."""
        client, connection, _ = _client([])
        client.record_loaded_version(_DAILY, 42)
        merge = _scripts(connection)[1]
        assert "MERGE INTO SCINTILLA.LOADED_VERSIONS" in merge
        assert "'SALES' AS table_name" in merge
        assert "42 AS table_version" in merge


class TestReplace:
    """The delete-then-copy replacement, in one transaction."""

    def test_whole_table_with_typed_and_raw_columns(self) -> None:
        """The COPY casts each column by name. It keeps the raw row."""
        client, connection, _ = _client([])
        client.replace(_TABLE, _snowflake.StagedLoad("run-123", 42, _COLUMNS))

        scripts = _scripts(connection)
        create, delete, select = scripts[0], scripts[1], scripts[2]
        sql, merge = scripts[3], scripts[4]
        assert "CREATE TABLE IF NOT EXISTS SCINTILLA.LOADED_VERSIONS" in create
        assert delete.index("BEGIN TRANSACTION") < delete.index("DELETE FROM")
        assert "DELETE FROM SCINTILLA.SALES\nWHERE TRUE;" in delete
        assert "MAX(table_version)" in select and "'SALES'" in select
        assert "COPY INTO SCINTILLA.SALES" in sql
        assert "42 AS table_version" in merge
        assert '"BUS_DT", "QTY", raw_data, _table_version' in sql
        assert '$1:"bus_dt"::DATE AS "BUS_DT"' in sql
        assert '$1:"qty"::NUMBER(18,2) AS "QTY"' in sql
        assert "$1 AS raw_data" in sql
        assert "@SCINTILLA.SALES_STAGE/run-123/" in sql
        assert "42 AS _table_version" in sql
        assert "USE_LOGICAL_TYPE = TRUE" in sql
        assert "FORCE = TRUE" in sql
        assert "COMMIT" not in sql
        connection.commit.assert_called_once()
        connection.rollback.assert_not_called()

    def test_only_the_given_values(self) -> None:
        """The DELETE quotes the column and lists each value."""
        client, connection, logger = _client([])
        client.replace(
            _DAILY,
            _snowflake.StagedLoad(
                "run-9", 42, _COLUMNS, ("2026-10-12", "202635")
            ),
        )
        sql = _scripts(connection)[1]
        assert "WHERE \"BUS_DT\" IN ('2026-10-12', '202635');" in sql
        client, connection, _ = _client([])
        client.replace(
            _DAILY,
            _snowflake.StagedLoad(
                "run-9",
                42,
                _COLUMNS,
                ("2026-10-12", "2026-10-11"),
                replace_from=True,
            ),
        )
        assert "WHERE \"BUS_DT\" >= '2026-10-11';" in _scripts(connection)[1]
        assert "2 bus_dt value(s)" in logger.info.call_args.args[0]

    @pytest.mark.parametrize(
        ("rows", "expected", "logged"),
        [
            (
                [
                    ("Statement executed successfully.",),
                    (5,),
                    ("s3://b/f1.parquet", "LOADED", 10, 10, 1, 0, None),
                    ("s3://b/f2.parquet", "LOADED", 7, 7, 1, 0, None),
                ],
                17,
                "DATA_DB.SCINTILLA.SALES: 17 row(s)",
            ),
            ([("Copy executed with 0 files processed.",)], None, "unknown"),
        ],
    )
    def test_counts_copy_rows_only(
        self,
        rows: list[tuple[Any, ...]],
        expected: Optional[int],
        logged: str,
    ) -> None:
        """Only COPY's per-file rows count. With none, the count is unknown."""
        client, _, logger = _client([[], [], [], rows])
        files = sum(len(row) > 3 for row in rows)
        loaded = client.replace(
            _TABLE,
            _snowflake.StagedLoad("run-123", 42, _COLUMNS, file_count=files),
        )
        assert loaded == expected
        assert logged in logger.info.call_args.args[0]

    def test_short_copy_rolls_back_the_delete(self) -> None:
        """A COPY that loads fewer files than the run staged keeps old rows."""
        client, connection, _ = _client(
            [[], [], [], [("Copy executed with 0 files processed.",)]]
        )
        with pytest.raises(RuntimeError, match="loaded 0 of 3 staged file"):
            client.replace(
                _TABLE,
                _snowflake.StagedLoad("run-1", 42, _COLUMNS, file_count=3),
            )
        connection.rollback.assert_called_once()
        connection.commit.assert_not_called()

    def test_newer_recorded_version_rolls_back(self) -> None:
        """A concurrent load that committed a newer version wins."""
        client, connection, _ = _client([[], [], [(9,)]])
        with pytest.raises(RuntimeError, match="has version 9"):
            client.replace(_TABLE, _snowflake.StagedLoad("run-1", 7, _COLUMNS))
        connection.rollback.assert_called_once()
        connection.commit.assert_not_called()
        assert not any("COPY INTO" in sql for sql in _scripts(connection))

    def test_failed_rollback_keeps_the_first_error(self) -> None:
        """The run reports the COPY failure, not the rollback failure."""
        client, connection, logger = _client([])
        connection.execute_stream.side_effect = [
            iter([[]]),
            RuntimeError("COPY failed"),
        ]
        connection.rollback.side_effect = snowflake_errors.OperationalError()
        with pytest.raises(RuntimeError, match="COPY failed"):
            client.replace(
                _TABLE, _snowflake.StagedLoad("run-1", 42, _COLUMNS)
            )
        assert "rollback failed" in logger.error.call_args.args[0]

    def test_failed_commit_rolls_back(self) -> None:
        """A failed COMMIT rolls back, and its error reaches the run."""
        client, connection, _ = _client([])
        connection.commit.side_effect = snowflake_errors.OperationalError()
        with pytest.raises(snowflake_errors.OperationalError):
            client.replace(
                _TABLE, _snowflake.StagedLoad("run-1", 42, _COLUMNS)
            )
        connection.rollback.assert_called_once()

    def test_failed_statement_rolls_back(self) -> None:
        """A failed statement keeps the old rows."""
        client, connection, _ = _client([])
        connection.execute_stream.side_effect = [
            iter([[]]),
            RuntimeError("COPY failed"),
        ]
        with pytest.raises(RuntimeError, match="COPY failed"):
            client.replace(
                _TABLE, _snowflake.StagedLoad("run-1", 42, _COLUMNS)
            )
        connection.rollback.assert_called_once()
        connection.commit.assert_not_called()

    @pytest.mark.parametrize(
        ("shared_table", "load", "message"),
        [
            (_TABLE, _snowflake.StagedLoad("run-1", 42), "no columns"),
            (
                _TABLE,
                _snowflake.StagedLoad("x/../y", 42, _COLUMNS),
                "not a plain id",
            ),
            *[
                (
                    _DAILY,
                    _snowflake.StagedLoad("run-1", 42, _COLUMNS, (value,)),
                    "characters that the DELETE does not accept",
                )
                for value in ("it's", "a\\b", "\\'", "x' OR '1'='1")
            ],
            (
                _DAILY,
                _snowflake.StagedLoad("run-1", 42, _COLUMNS),
                "no bus_dt values",
            ),
        ],
    )
    def test_incomplete_load_stops_before_any_sql(
        self,
        shared_table: _constants.SharedTable,
        load: _snowflake.StagedLoad,
        message: str,
    ) -> None:
        """No schema would lose the typed columns. No values is invalid SQL."""
        client, connection, _ = _client([])
        with pytest.raises(ValueError, match=message):
            client.replace(shared_table, load)
        connection.execute_stream.assert_not_called()


class TestFeeds:
    """A client works on the schema and versions table of its own feed."""

    def test_ca_client_uses_the_ca_schema_and_versions_table(self) -> None:
        """Schema, table and versions table all come from the CA feed."""
        ca_table = _constants.SharedTable(
            "table", "SALES", feed=_constants.CA_FEED
        )
        client, connection, _ = _client([], _constants.CA_FEED)
        client.record_loaded_version(ca_table, 9)
        client.table_columns(ca_table)
        scripts = "\n".join(_scripts(connection))
        assert "SCINTILLA_CA.LOADED_VERSIONS" in scripts
        assert "table_schema = 'SCINTILLA_CA'" in scripts
        assert "SCINTILLA.LOADED_VERSIONS" not in scripts

    def test_table_of_another_feed_stops_before_any_sql(self) -> None:
        """A US table never loads through a CA client."""
        client, connection, _ = _client([], _constants.CA_FEED)
        us_table = _constants.SharedTable("table", "SALES")
        with pytest.raises(ValueError, match="belongs to feed 'us'"):
            client.record_loaded_version(us_table, 9)
        with pytest.raises(ValueError, match="belongs to feed 'us'"):
            client.create_table(us_table, ())
        connection.execute_stream.assert_not_called()


def _client(
    responses: list[list[tuple[Any, ...]]],
    feed: _constants.Feed = _constants.US_FEED,
) -> tuple[_snowflake.Client, mock.MagicMock, mock.MagicMock]:
    """A client whose connection answers each script with the next response.

    Each response is the rows of one cursor. A script yields cursors.
    """
    connection = mock.MagicMock()
    connection.database = "DATA_DB"
    connection.execute_stream.side_effect = [
        iter([rows]) for rows in responses
    ] + [iter([]) for _ in range(20)]
    logger = mock.MagicMock()
    return _snowflake.Client(logger, connection, feed), connection, logger


def _col(
    name: str,
    reported: str,
    precision: Optional[int] = None,
    scale: Optional[int] = None,
) -> tuple[str, str, Optional[int], Optional[int]]:
    """One information_schema row: name, type, precision and scale."""
    return (name, reported, precision, scale)


def _scripts(connection: mock.MagicMock) -> list[str]:
    """The SQL text of every script the connection executed."""
    scripts = []
    for call in connection.execute_stream.call_args_list:
        stream: io.StringIO = call.args[0]
        scripts.append(stream.getvalue())
    return scripts
