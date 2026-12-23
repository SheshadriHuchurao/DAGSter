"""Unit tests for checkpoint helpers in migrated_new_horizon_monthly."""

from unittest import mock

import pandas as pd
import pytest

from sharkninja.migrated_new_horizon_monthly import base, checkpoint


def test_ensure_checkpoint_table_executes_create_query() -> None:
    """Checkpoint table creation executes CREATE TABLE IF NOT EXISTS."""
    cursor = mock.MagicMock()

    checkpoint.ensure_checkpoint_table(cursor, ("TEST_DB", "INGEST"))

    cursor.execute.assert_called_once()
    create_query = cursor.execute.call_args[0][0]
    assert "CREATE TABLE IF NOT EXISTS" in create_query
    assert "TEST_DB.INGEST.NEW_HORIZON_MONTHLY_FILE_CHECKPOINT" in create_query
    assert "SFTP_FILE_PATH VARCHAR(16777216)" in create_query


def test_is_file_processed_returns_true_when_count_exists() -> None:
    """Processed-file check returns true when count is positive."""
    cursor = mock.MagicMock()
    cursor.fetchone.return_value = (1,)

    result = checkpoint.is_file_processed(
        cursor,
        ("TEST_DB", "INGEST"),
        (
            "SOURCE_A",
            "/NewHorizons/NewHorizons/Export_from_NH/source_a.csv",
            "2026-02-01 00:00:00",
        ),
    )

    assert result is True
    cursor.execute.assert_called_once()


def test_is_file_processed_returns_false_when_no_count() -> None:
    """Processed-file check returns false when no matching row exists."""
    cursor = mock.MagicMock()
    cursor.fetchone.return_value = (0,)

    result = checkpoint.is_file_processed(
        cursor,
        ("TEST_DB", "INGEST"),
        (
            "SOURCE_A",
            "/NewHorizons/NewHorizons/Export_from_NH/source_a.csv",
            "2026-02-01 00:00:00",
        ),
    )

    assert result is False
    cursor.execute.assert_called_once()


def test_mark_file_processed_executes_insert_query() -> None:
    """Marking a file processed writes an INSERT checkpoint row."""
    cursor = mock.MagicMock()

    checkpoint.mark_file_processed(
        cursor,
        ("TEST_DB", "INGEST"),
        (
            "SOURCE_A",
            "/NewHorizons/NewHorizons/Export_from_NH/source_a.csv",
            "2026-02-01 00:00:00",
        ),
    )

    cursor.execute.assert_called_once()
    query = cursor.execute.call_args[0][0]
    assert (
        "INSERT INTO TEST_DB.INGEST.NEW_HORIZON_MONTHLY_FILE_CHECKPOINT"
        in query
    )
    assert "'SOURCE_A'" in query


def test_s3_csv_to_snowflake_skips_file_when_already_processed(
    monkeypatch,
) -> None:
    """When checkpoint exists, load path skips reprocessing staged file."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    logger = mock.MagicMock()
    mapping = {
        "source_job": "SOURCE_A",
        "s3_filename": "SOURCE_A",
        "snowflake_database": "TEST_DB",
        "snowflake_schema": "INGEST",
        "snowflake_table": "TABLE_A",
    }

    class _FakeMonthlyClient:
        def __init__(self, logger, connection, settings) -> None:
            """Stores constructor args for test-only fake client."""
            self.logger = logger
            self.connection = connection
            self.settings = settings

        def ensure_file_format_exists(self) -> None:
            """No-op for test."""
            return None

        def ensure_stage_exists(self) -> None:
            """No-op for test."""
            return None

    monkeypatch.setattr(
        base,
        "_get_settings",
        lambda: {
            "snowflake_database": "TEST_DB",
            "snowflake_schema": "INGEST",
        },
    )
    monkeypatch.setattr(
        base,
        "_get_snowflake_config",
        lambda *_a, **_k: {
            "account": "acct",
            "database": "TEST_DB",
            "schema": "INGEST",
            "warehouse": "WH",
            "role": "ROLE",
        },
    )
    monkeypatch.setattr(base.snowflake.connector, "connect", lambda **_k: conn)
    monkeypatch.setattr(
        base,
        "_NewHorizonMonthlySnowflakeClient",
        _FakeMonthlyClient,
    )
    monkeypatch.setattr(
        base,
        "_query_to_dataframe",
        lambda *_a, **_k: pd.DataFrame(
            [{"name": "s3://bucket/path/file.csv"}]
        ),
    )
    monkeypatch.setattr(base, "is_file_processed", lambda *_a, **_k: True)
    ensure_table = mock.MagicMock()
    create_temp = mock.MagicMock()
    copy_into = mock.MagicMock()
    append_from = mock.MagicMock()
    mark_processed = mock.MagicMock()
    ensure_checkpoint = mock.MagicMock()
    monkeypatch.setattr(base, "_ensure_table_exists_and_columns", ensure_table)
    monkeypatch.setattr(base, "_create_temp_table", create_temp)
    monkeypatch.setattr(base, "_copy_into_temp_table", copy_into)
    monkeypatch.setattr(base, "_append_from_temp_table", append_from)
    monkeypatch.setattr(base, "mark_file_processed", mark_processed)
    monkeypatch.setattr(base, "ensure_checkpoint_table", ensure_checkpoint)

    base.s3_csv_to_snowflake("folder/", [mapping], logger)

    ensure_table.assert_not_called()
    create_temp.assert_not_called()
    copy_into.assert_not_called()
    append_from.assert_not_called()
    mark_processed.assert_not_called()
    ensure_checkpoint.assert_called_once()


def test_s3_csv_to_snowflake_uses_source_file_posted_at_for_checkpoint(
    monkeypatch,
) -> None:
    """Checkpoint identity prefers source_file_posted_at when provided."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    logger = mock.MagicMock()
    mapping = {
        "source_job": "SOURCE_A",
        "s3_filename": "SOURCE_A",
        "snowflake_database": "TEST_DB",
        "snowflake_schema": "INGEST",
        "snowflake_table": "TABLE_A",
    }

    class _FakeMonthlyClient:
        def __init__(self, logger, connection, settings) -> None:
            """Stores constructor args for test-only fake client."""
            self.logger = logger
            self.connection = connection
            self.settings = settings

        def ensure_file_format_exists(self) -> None:
            """No-op for test."""
            return None

        def ensure_stage_exists(self) -> None:
            """No-op for test."""
            return None

    identity_calls: list[tuple[str, str, str]] = []

    def _fake_is_file_processed(_cursor, _table_ref, file_identity, **_kwargs):
        identity_calls.append(file_identity)
        return True

    monkeypatch.setattr(
        base,
        "_get_settings",
        lambda: {
            "snowflake_database": "TEST_DB",
            "snowflake_schema": "INGEST",
        },
    )
    monkeypatch.setattr(
        base,
        "_get_snowflake_config",
        lambda *_a, **_k: {
            "account": "acct",
            "database": "TEST_DB",
            "schema": "INGEST",
            "warehouse": "WH",
            "role": "ROLE",
        },
    )
    monkeypatch.setattr(base.snowflake.connector, "connect", lambda **_k: conn)
    monkeypatch.setattr(
        base,
        "_NewHorizonMonthlySnowflakeClient",
        _FakeMonthlyClient,
    )
    monkeypatch.setattr(
        base,
        "_query_to_dataframe",
        lambda *_a, **_k: pd.DataFrame(
            [
                {
                    "name": "s3://bucket/path/file.csv",
                    "last_modified": "OLD_VALUE",
                }
            ]
        ),
    )
    monkeypatch.setattr(base, "is_file_processed", _fake_is_file_processed)
    monkeypatch.setattr(base, "ensure_checkpoint_table", lambda *a, **k: None)

    base.s3_csv_to_snowflake(
        "folder/",
        [mapping],
        logger,
        source_file_posted_at="2026-02-27 01:00:07",
        source_sftp_file_path="/NewHorizons/NewHorizons/Export_from_NH/source_a.csv",
    )

    assert identity_calls == [
        (
            "SOURCE_A",
            "/NewHorizons/NewHorizons/Export_from_NH/source_a.csv",
            "2026-02-27 01:00:07",
        )
    ]


def test_s3_csv_to_snowflake_uses_latest_staged_file_in_checkpoint_mode(
    monkeypatch,
) -> None:
    """Only latest staged file is processed when SFTP checkpoint mode is active."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    logger = mock.MagicMock()
    mapping = {
        "source_job": "SOURCE_A",
        "s3_filename": "SOURCE_A",
        "snowflake_database": "TEST_DB",
        "snowflake_schema": "INGEST",
        "snowflake_table": "TABLE_A",
    }
    files_df = pd.DataFrame(
        [
            {
                "name": "s3://bucket/path/old.csv",
                "last_modified": "Thu, 27 Feb 2026 01:00:00 GMT",
            },
            {
                "name": "s3://bucket/path/new.csv",
                "last_modified": "Thu, 27 Feb 2026 01:30:00 GMT",
            },
        ]
    )

    class _FakeMonthlyClient:
        def __init__(self, logger, connection, settings) -> None:
            """Stores constructor args for test-only fake client."""
            self.logger = logger
            self.connection = connection
            self.settings = settings

        def ensure_file_format_exists(self) -> None:
            """No-op for test."""
            return None

        def ensure_stage_exists(self) -> None:
            """No-op for test."""
            return None

    processed_files: list[str] = []

    monkeypatch.setattr(
        base,
        "_get_settings",
        lambda: {
            "snowflake_database": "TEST_DB",
            "snowflake_schema": "INGEST",
        },
    )
    monkeypatch.setattr(
        base,
        "_get_snowflake_config",
        lambda *_a, **_k: {
            "account": "acct",
            "database": "TEST_DB",
            "schema": "INGEST",
            "warehouse": "WH",
            "role": "ROLE",
        },
    )
    monkeypatch.setattr(base.snowflake.connector, "connect", lambda **_k: conn)
    monkeypatch.setattr(
        base,
        "_NewHorizonMonthlySnowflakeClient",
        _FakeMonthlyClient,
    )
    monkeypatch.setattr(base, "ensure_checkpoint_table", lambda *a, **k: None)
    monkeypatch.setattr(base, "_query_to_dataframe", lambda *a, **k: files_df)

    def _fake_process_staged_file(
        _context, _mapping, file_row, *_a, **_k
    ) -> None:
        processed_files.append(file_row["name"])

    monkeypatch.setattr(
        base, "_process_staged_file", _fake_process_staged_file
    )

    base.s3_csv_to_snowflake(
        "folder/",
        [mapping],
        logger,
        source_file_posted_at="2026-02-27 01:00:07",
    )

    assert processed_files == ["s3://bucket/path/new.csv"]


def test_s3_csv_to_snowflake_raises_when_copy_into_fails(
    monkeypatch,
) -> None:
    """COPY INTO LOAD_FAILED raises runtime error and skips append/mark."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    logger = mock.MagicMock()
    mapping = {
        "source_job": "SOURCE_A",
        "s3_filename": "SOURCE_A",
        "snowflake_database": "TEST_DB",
        "snowflake_schema": "INGEST",
        "snowflake_table": "TABLE_A",
    }

    class _FakeMonthlyClient:
        def __init__(self, logger, connection, settings) -> None:
            """Stores constructor args for test-only fake client."""
            self.logger = logger
            self.connection = connection
            self.settings = settings

        def ensure_file_format_exists(self) -> None:
            """No-op for test."""
            return None

        def ensure_stage_exists(self) -> None:
            """No-op for test."""
            return None

    monkeypatch.setattr(
        base,
        "_get_settings",
        lambda: {
            "snowflake_database": "TEST_DB",
            "snowflake_schema": "INGEST",
        },
    )
    monkeypatch.setattr(
        base,
        "_get_snowflake_config",
        lambda *_a, **_k: {
            "account": "acct",
            "database": "TEST_DB",
            "schema": "INGEST",
            "warehouse": "WH",
            "role": "ROLE",
        },
    )
    monkeypatch.setattr(base.snowflake.connector, "connect", lambda **_k: conn)
    monkeypatch.setattr(
        base,
        "_NewHorizonMonthlySnowflakeClient",
        _FakeMonthlyClient,
    )
    monkeypatch.setattr(
        base,
        "_query_to_dataframe",
        lambda *_a, **_k: pd.DataFrame(
            [{"name": "s3://bucket/path/file.csv"}]
        ),
    )
    monkeypatch.setattr(base, "ensure_checkpoint_table", lambda *a, **k: None)
    monkeypatch.setattr(base, "is_file_processed", lambda *_a, **_k: False)
    monkeypatch.setattr(
        base, "_ensure_table_exists_and_columns", lambda *a, **k: None
    )
    monkeypatch.setattr(base, "_create_temp_table", lambda *a, **k: None)
    monkeypatch.setattr(
        base, "_copy_into_temp_table", lambda *a, **k: ("LOAD_FAILED",)
    )
    append_from = mock.MagicMock()
    mark_processed = mock.MagicMock()
    monkeypatch.setattr(base, "_append_from_temp_table", append_from)
    monkeypatch.setattr(base, "mark_file_processed", mark_processed)

    with pytest.raises(RuntimeError, match="COPY INTO failed"):
        base.s3_csv_to_snowflake("folder/", [mapping], logger)

    append_from.assert_not_called()
    mark_processed.assert_not_called()
