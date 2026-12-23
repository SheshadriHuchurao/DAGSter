"""Integration tests of the TEEXMA Snowflake load transaction (dev only, not in CI).

Run on request: pytest tests/integration/test_teexma.py
"""

import gzip
import json
import logging
import pathlib
import uuid
from collections.abc import Iterator
from typing import Any

import dotenv
import pytest
from snowflake.connector import connection as snowflake_connection
from snowflake.connector import errors as snowflake_errors

from sharkninja import definitions
from sharkninja.common import env_id
from sharkninja.teexma import _constants, _snowflake

_OLD_RECORD = {"snapshot": "old"}
_NEW_RECORDS = [{"snapshot": "new", "id": 1}, {"snapshot": "new", "id": 2}]
_RUN_FOLDER = "run_1"
_SCHEMA_PREFIX = "TEEXMA_IT_"
_SUFFIX_LENGTH = 8
_DATABASE_ENV_VAR = "SNOWFLAKE_DATABASE"


@pytest.fixture(name="connection")
def fixture_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[snowflake_connection.SnowflakeConnection]:
    """A connection to the development database of the developer."""
    dotenv.load_dotenv()
    if env_id.environment != env_id.Environment.DEV:
        pytest.skip("These tests run only in the development environment")
    # load_dotenv keeps a variable already set in the shell.
    # Read the developer's database from the .env file instead.
    database = dotenv.dotenv_values().get(_DATABASE_ENV_VAR)
    if not database:
        pytest.skip(f"Set {_DATABASE_ENV_VAR} in the .env file")
    monkeypatch.setenv(_DATABASE_ENV_VAR, database)
    resources = dict(definitions.defs.resources or {})
    resource = resources["snowflake"]
    with resource.process_config_and_initialize().get_connection() as conn:
        assert _fetch_one(conn, "SELECT CURRENT_DATABASE()") != (None,)
        yield conn


@pytest.fixture(name="client")
def fixture_client(
    connection: snowflake_connection.SnowflakeConnection,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[_snowflake.Client]:
    """A TEEXMA client on a new schema with tables that hold one old row.

    The fixture drops the schema after the test.
    """
    suffix = uuid.uuid4().hex[:_SUFFIX_LENGTH].upper()
    schema = f"{_SCHEMA_PREFIX}{suffix}"
    monkeypatch.setattr(_constants, "SCHEMA_NAME", schema)
    client = _snowflake.Client(logging.getLogger(__name__), connection)
    try:
        client.create_and_set_schema()
        for data_set in _constants.DATA_SETS:
            table = _constants.table_name(data_set)
            client.create_table(table)
            _execute(
                connection,
                f"CREATE STAGE {_constants.stage_name(data_set)}",
            )
            _execute(
                connection,
                f"INSERT INTO {table} ({_constants.RECORD_COLUMN}, _loaded_at)"
                " SELECT PARSE_JSON(%s), CURRENT_TIMESTAMP()",
                (json.dumps(_OLD_RECORD),),
            )
        yield client
    finally:
        _execute(connection, f"DROP SCHEMA IF EXISTS {schema}")


def test_matching_counts_commit_every_table(
    client: _snowflake.Client,
    connection: snowflake_connection.SnowflakeConnection,
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a load with the expected counts replaces every table."""
    for data_set in _constants.DATA_SETS:
        _put_records(connection, tmp_path, data_set, _NEW_RECORDS)
    expected = {
        data_set: len(_NEW_RECORDS) for data_set in _constants.DATA_SETS
    }

    loaded = client.load_snapshot(_RUN_FOLDER, expected)

    assert loaded == expected
    for data_set in _constants.DATA_SETS:
        assert _counts(connection, data_set) == (2, 0)


def test_count_mismatch_rolls_back_every_table(
    client: _snowflake.Client,
    connection: snowflake_connection.SnowflakeConnection,
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a count mismatch keeps the old rows after all 8 COPYs ran.

    This shows that TRUNCATE and COPY INTO do not commit on their own.
    """
    for data_set in _constants.DATA_SETS:
        _put_records(connection, tmp_path, data_set, _NEW_RECORDS)
    expected = {
        data_set: len(_NEW_RECORDS) for data_set in _constants.DATA_SETS
    }
    expected[_constants.DATA_SETS[-1]] += 1

    with pytest.raises(_snowflake.LoadError):
        client.load_snapshot(_RUN_FOLDER, expected)

    _assert_old_snapshot(connection)


def test_failed_copy_rolls_back_earlier_tables(
    client: _snowflake.Client,
    connection: snowflake_connection.SnowflakeConnection,
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a failed COPY keeps the old rows in the tables before it.

    The connection must also have no open transaction after the failure.
    """
    *good_data_sets, bad_data_set = _constants.DATA_SETS
    for data_set in good_data_sets:
        _put_records(connection, tmp_path, data_set, _NEW_RECORDS)
    _put_file(connection, tmp_path, bad_data_set, b"{not json\n")
    expected = {
        data_set: len(_NEW_RECORDS) for data_set in _constants.DATA_SETS
    }

    with pytest.raises(snowflake_errors.Error):
        client.load_snapshot(_RUN_FOLDER, expected)

    assert _fetch_one(connection, "SELECT CURRENT_TRANSACTION()") == (None,)
    _assert_old_snapshot(connection)


def _assert_old_snapshot(
    conn: snowflake_connection.SnowflakeConnection,
) -> None:
    for data_set in _constants.DATA_SETS:
        assert _counts(conn, data_set) == (1, 1), data_set


def _counts(
    conn: snowflake_connection.SnowflakeConnection, data_set: str
) -> tuple[Any, ...]:
    """The row count and the old-row count of a data set table."""
    return _fetch_one(
        conn,
        f"SELECT COUNT(*), COALESCE(COUNT_IF({_constants.RECORD_COLUMN}:snapshot = 'old'), 0)"
        f" FROM {_constants.table_name(data_set)}",
    )


def _put_records(
    conn: snowflake_connection.SnowflakeConnection,
    tmp_path: pathlib.Path,
    data_set: str,
    records: list[dict[str, Any]],
) -> None:
    lines = "".join(json.dumps(record) + "\n" for record in records)
    _put_file(conn, tmp_path, data_set, lines.encode("utf-8"))


def _put_file(
    conn: snowflake_connection.SnowflakeConnection,
    tmp_path: pathlib.Path,
    data_set: str,
    content: bytes,
) -> None:
    """Uploads gzipped content to the run folder of a data set stage."""
    path = tmp_path / data_set / "part_0000.json.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(content))
    _execute(
        conn,
        f"PUT file://{path.as_posix()}"
        f" @{_constants.stage_name(data_set)}/{_RUN_FOLDER}/"
        " AUTO_COMPRESS=FALSE",
    )


def _execute(
    conn: snowflake_connection.SnowflakeConnection,
    sql: str,
    params: tuple[Any, ...] = (),
) -> None:
    with conn.cursor() as cursor:
        cursor.execute(sql, params or None)


def _fetch_one(
    conn: snowflake_connection.SnowflakeConnection, sql: str
) -> tuple[Any, ...]:
    with conn.cursor() as cursor:
        cursor.execute(sql)
        row = cursor.fetchone()
    assert isinstance(row, tuple)
    return row
