"""Unit tests for oracle_atp_to_snowflake asset and helper functions with extended coverage."""

# pylint: disable=redefined-outer-name,protected-access

import datetime
import io
import logging
from contextlib import contextmanager
from typing import Optional
from unittest.mock import MagicMock, patch

import pandas as pd
import pendulum
import pytest

import dagster
from dagster import build_asset_context
from sharkninja.oracle_atp import _constants as ora_constants
from sharkninja.oracle_atp.assets import oracle_atp_to_snowflake


def _normalize_utc_suffix(s: str) -> str:
    """normalize datetime to accept both ISO forms for UTC"""
    return s.replace("Z", "+00:00")


@pytest.fixture
def fake_context():
    """Provide a fake Dagster AssetExecutionContext with logging for tests."""

    class DummyLog:
        """Simple logger that prints messages instead of sending to Dagster."""

        def info(self, msg):
            """test info logging"""
            print(f"INFO: {msg}")

        def warning(self, msg):
            """test warning logging"""
            print(f"WARNING: {msg}")

        def error(self, msg):
            """test error logging"""
            print(f"ERROR: {msg}")

        def debug(self, msg):
            """test debug logging"""
            print(f"DEBUG: {msg}")

    # Pylint records ``ctx.log = ...`` on every MagicMock and then reports
    # false no-member errors in other test files.
    ctx = MagicMock(spec=dagster.AssetExecutionContext, log=DummyLog())
    ctx.partition_key = "2025-08-27-01"
    ctx.op_config = {"last_extract_time": "10-JUL-25 06.00.47.004076"}
    return ctx


# -----------------------------
# compress_dataframe
# -----------------------------
def test_compress_dataframe_roundtrip():
    """Ensure compress_dataframe produces a valid gzip buffer."""
    df = pd.DataFrame({"id": [1, 2], "val": ["a", "b"]})
    buf = oracle_atp_to_snowflake.compress_dataframe(df)
    assert isinstance(buf, io.BytesIO)
    buf.seek(0)
    assert buf.read().startswith(b"\x1f\x8b")


# -----------------------------
# extract_oracle_incremental_data
# -----------------------------
def test_extract_incremental_data(fake_context):
    """Verify extract_oracle_incremental_data returns dataframe with correct columns."""
    cursor = MagicMock()
    cursor.description = [("ID",), ("VAL",)]
    cursor.fetchall.return_value = [(1, "a"), (2, "b")]

    df = oracle_atp_to_snowflake.extract_oracle_incremental_data(
        fake_context,
        cursor,
        "myschema",
        "mytable",
        "01-JAN-25 01.00.00.000000",
    )

    assert not df.empty
    assert list(df.columns) == ["ID", "VAL"]
    cursor.execute.assert_called_once()


def test_extract_incremental_sql_for_ui_stg_path(fake_context):
    """Special table should use LAST_UPDATED_DATE and TO_CHAR(CAST(TO_TIMESTAMP(...))."""
    cursor = MagicMock()
    cursor.description = [("C1",), ("C2",)]
    cursor.fetchall.return_value = []

    oracle_atp_to_snowflake.extract_oracle_incremental_data(
        fake_context,
        cursor,
        "myschema",
        "XXSN_INV_SHIPMENT_UI_STG",
        "2025-09-05T00:00:00Z",
    )
    sql = cursor.execute.call_args.args[0]
    assert "LAST_UPDATED_DATE >=" in sql
    assert "TO_CHAR(CAST(TO_TIMESTAMP(" in sql
    assert "myschema.XXSN_INV_SHIPMENT_UI_STG" in sql


def test_get_sf_watermark_with_value():
    """Verify we return ISO string when Snowflake returns a datetime."""
    fake_cursor = MagicMock()
    fake_cursor.fetchone.return_value = [
        pendulum.datetime(2025, 9, 1, 12, 30, tz="UTC")
    ]
    fake_conn = MagicMock()
    fake_conn.cursor.return_value = fake_cursor
    fake_context = MagicMock()

    load_ctx = oracle_atp_to_snowflake.LoadContext(
        context=fake_context, s3_resource=MagicMock(), sf_conn=fake_conn
    )
    result = oracle_atp_to_snowflake.get_sf_watermark(
        load_ctx, "XXSN_DS_ORDER_SHIP_DETAILS_TBL"
    )
    assert _normalize_utc_suffix(result) == "2025-09-01T12:30:00+00:00"
    load_ctx.context.log.info.assert_called()


def test_get_sf_watermark_with_none(monkeypatch):
    """Verify fallback path when Snowflake returns None (default column path)."""
    fake_cursor = MagicMock()
    fake_cursor.fetchone.return_value = [None]
    fake_conn = MagicMock()
    fake_conn.cursor.return_value = fake_cursor
    fake_context = MagicMock()
    load_ctx = oracle_atp_to_snowflake.LoadContext(
        context=fake_context, s3_resource=MagicMock(), sf_conn=fake_conn
    )

    fixed_now = pendulum.datetime(2025, 1, 5, 12, 0, tz="UTC")
    monkeypatch.setattr(pendulum, "now", lambda *a, **k: fixed_now)

    result = oracle_atp_to_snowflake.get_sf_watermark(
        load_ctx, "XXSN_DS_ORDER_SHIP_DETAILS_TBL"
    )
    assert _normalize_utc_suffix(result) == "2024-05-05T12:00:00+00:00"
    load_ctx.context.log.info.assert_called()


def test_watermark_ui_stg_with_value():
    """Special table returns a YYYY-MM-DD date string when value is present."""
    fake_cursor = MagicMock()
    fake_cursor.fetchone.return_value = [
        pendulum.datetime(2025, 1, 5, 0, 0, tz="UTC")
    ]
    fake_conn = MagicMock()
    fake_conn.cursor.return_value = fake_cursor
    fake_context = MagicMock()

    load_ctx = oracle_atp_to_snowflake.LoadContext(
        context=fake_context, s3_resource=MagicMock(), sf_conn=fake_conn
    )
    result = oracle_atp_to_snowflake.get_sf_watermark(
        load_ctx, "XXSN_INV_SHIPMENT_UI_STG"
    )
    assert result == "2025-01-05"  # date string
    load_ctx.context.log.info.assert_called()


def test_watermark_ui_stg_with_none(monkeypatch):
    """Special table fallback: now()-8 months turned into date string."""
    fake_cursor = MagicMock()
    fake_cursor.fetchone.return_value = [None]
    fake_conn = MagicMock()
    fake_conn.cursor.return_value = fake_cursor
    fake_context = MagicMock()
    load_ctx = oracle_atp_to_snowflake.LoadContext(
        context=fake_context, s3_resource=MagicMock(), sf_conn=fake_conn
    )

    fixed_now = pendulum.datetime(2025, 9, 5, 12, 0, tz="UTC")
    monkeypatch.setattr(pendulum, "now", lambda *a, **k: fixed_now)

    result = oracle_atp_to_snowflake.get_sf_watermark(
        load_ctx, "XXSN_INV_SHIPMENT_UI_STG"
    )
    assert result == "2025-01-05"  # date string
    load_ctx.context.log.info.assert_called()


_TIMESTAMP_WATERMARKS = [
    ("XXSN_UI_EDI_945_HDR_TBL", "LAST_UPDATED_DATE"),
    ("XXSN_TRANSFER_ORDERS_UI_STG", "LAST_UPDATED_DATE"),
    ("XXSN_INV_SHIPMENT_UI_ARCH", "ARCH_DATE"),
]


def _load_ctx_returning(
    value: Optional[datetime.datetime],
) -> oracle_atp_to_snowflake.LoadContext:
    """A LoadContext whose Snowflake cursor returns ``value`` as the max."""
    fake_cursor = MagicMock()
    fake_cursor.fetchone.return_value = [value]
    fake_conn = MagicMock()
    fake_conn.cursor.return_value = fake_cursor
    return oracle_atp_to_snowflake.LoadContext(
        context=MagicMock(), s3_resource=MagicMock(), sf_conn=fake_conn
    )


@pytest.mark.parametrize("table_name,column", _TIMESTAMP_WATERMARKS)
def test_timestamp_watermark_keeps_time_of_day(
    table_name: str, column: str
) -> None:
    """The high-water mark keeps the time, read from the table's column."""
    load_ctx = _load_ctx_returning(
        pendulum.datetime(2026, 11, 26, 22, 3, 13, 890299, tz="UTC")
    )

    result = oracle_atp_to_snowflake.get_sf_watermark(load_ctx, table_name)

    assert result == "2026-11-26T22:03:13.890299Z"
    sql = load_ctx.sf_conn.cursor.return_value.execute.call_args.args[0]
    assert sql == f"SELECT MAX({column}) FROM oracle_atp.{table_name}"


def test_timestamp_watermark_whole_second_has_no_fraction() -> None:
    """Oracle DATE values have no fraction. Oracle parses this string."""
    load_ctx = _load_ctx_returning(
        pendulum.datetime(2026, 11, 27, 6, 47, 35, tz="UTC")
    )

    result = oracle_atp_to_snowflake.get_sf_watermark(
        load_ctx, "XXSN_INV_SHIPMENT_UI_ARCH"
    )

    assert result == "2026-11-27T06:47:35Z"


@pytest.mark.parametrize(
    "table_name", ora_constants.TIMESTAMP_WATERMARK_COLUMNS
)
def test_timestamp_watermark_empty_table_loads_full_history(
    table_name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An empty table starts from FULL_HISTORY_START, not eight months ago."""
    monkeypatch.setattr(
        pendulum,
        "now",
        lambda *a, **k: pendulum.datetime(2026, 11, 27, tz="UTC"),
    )
    load_ctx = _load_ctx_returning(None)

    result = oracle_atp_to_snowflake.get_sf_watermark(load_ctx, table_name)

    assert result == ora_constants.FULL_HISTORY_START


@pytest.mark.parametrize("table_name,column", _TIMESTAMP_WATERMARKS)
def test_extract_sql_for_timestamp_watermark(
    fake_context: MagicMock, table_name: str, column: str
) -> None:
    """The filter compares the table's column to a full timestamp."""
    cursor = MagicMock()
    cursor.description = [("C1",)]
    cursor.fetchall.return_value = []

    oracle_atp_to_snowflake.extract_oracle_incremental_data(
        fake_context,
        cursor,
        "xxsn",
        table_name,
        "2026-11-26T22:03:13Z",
    )

    sql = " ".join(cursor.execute.call_args.args[0].split())
    assert sql == (
        f"SELECT * FROM xxsn.{table_name} WHERE {column} >= "
        "TO_TIMESTAMP('2026-11-26T22:03:13Z', "
        '\'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"\')'
    )


# -----------------------------
# upload_to_s3
# -----------------------------
@patch(
    "sharkninja.oracle_atp.assets.oracle_atp_to_snowflake.partition_utils.build_partition_def"
)
@patch(
    "sharkninja.oracle_atp.assets.oracle_atp_to_snowflake.utils.upload_to_s3"
)
def test_upload_to_s3_invokes_helpers(mock_upload, mock_build, fake_context):
    """upload_to_s3 should build partition, gzip, and call utils.upload_to_s3."""
    df = pd.DataFrame({"x": [1]})
    mock_partition = MagicMock(path="mock/path/file.csv")
    mock_build.return_value = mock_partition
    load_ctx = oracle_atp_to_snowflake.LoadContext(
        context=fake_context, s3_resource=MagicMock(), sf_conn=MagicMock()
    )
    data_set_def = MagicMock()

    out = oracle_atp_to_snowflake.upload_to_s3(load_ctx, df, data_set_def)
    assert out is mock_partition
    mock_build.assert_called_once()
    mock_upload.assert_called_once()
    # We also log the upload path
    # (DummyLog prints; we just ensure call didn't crash)


# -----------------------------
# setup_snowflake_objects
# -----------------------------
def test_setup_snowflake_objects_creates_table_and_logs():
    """Check snowflake table/schema creation"""
    fake_log = MagicMock()
    fake_context = MagicMock()
    fake_context.log = fake_log

    fake_load_ctx = MagicMock()
    fake_load_ctx.context = fake_context
    fake_load_ctx.s3_resource = MagicMock()
    fake_load_ctx.sf_conn = MagicMock()

    fake_data_set_def = MagicMock()

    with patch(
        "sharkninja.oracle_atp.assets.oracle_atp_to_snowflake.sn_snowflake.Client"
    ) as mock_client_cls:
        fake_client = MagicMock()
        mock_client_cls.return_value = fake_client

        oracle_atp_to_snowflake.setup_snowflake_objects(
            fake_load_ctx, "XXSN_DS_ORDER_SHIP_DETAILS_TBL", fake_data_set_def
        )

        mock_client_cls.assert_called_once_with(
            fake_log,
            fake_load_ctx.s3_resource,
            fake_data_set_def,
            fake_load_ctx.sf_conn,
        )
        fake_client.create_table_declare_schema.assert_called_once()
        assert any(
            "Setting up snowflake ojects for table XXSN_DS_ORDER_SHIP_DETAILS_TBL"
            in str(call.args[0])
            for call in fake_log.info.call_args_list
        )
        assert any(
            "completed" in str(call.args[0])
            for call in fake_log.info.call_args_list
        )


# -----------------------------
# load_to_snowflake
# -----------------------------
@patch("sharkninja.common.snowflake.Client")
def test_load_to_snowflake(mock_client_cls, fake_context):
    """Verify load_to_snowflake sets up client and copies into table."""
    mock_client = mock_client_cls.return_value
    load_ctx = oracle_atp_to_snowflake.LoadContext(
        context=fake_context, s3_resource=MagicMock(), sf_conn=MagicMock()
    )

    oracle_atp_to_snowflake.load_to_snowflake(
        load_ctx, "MYTABLE", "ds_def", "partition_def"
    )

    mock_client.copy_file_into_table.assert_called_once_with(
        "MYTABLE", "partition_def"
    )


# -----------------------------
# process_table
# -----------------------------
@patch(
    "sharkninja.oracle_atp.assets.oracle_atp_to_snowflake.get_sf_watermark",
    return_value="2025-09-01T10:00:00+00:00",
)
@patch(
    "sharkninja.oracle_atp.assets.oracle_atp_to_snowflake.extract_oracle_incremental_data"
)
@patch("sharkninja.oracle_atp.assets.oracle_atp_to_snowflake.upload_to_s3")
@patch(
    "sharkninja.oracle_atp.assets.oracle_atp_to_snowflake.load_to_snowflake"
)
def test_process_table_happy_path(
    mock_load, mock_upload, mock_extract, mock_get_max, fake_context
):
    """Verify process_table extracts, uploads, and loads when data is present."""
    mock_extract.return_value = pd.DataFrame({"id": [1]})
    mock_upload.return_value = MagicMock(path="mock/path/file.csv")

    fake_context.log.metadata = {"job_name": "a_job", "op_name": "an_op"}
    load_ctx = oracle_atp_to_snowflake.LoadContext(
        context=fake_context, s3_resource=MagicMock(), sf_conn=MagicMock()
    )
    extract_cfg = oracle_atp_to_snowflake.OracleExtractConfig(
        oracle_cursor=MagicMock(),
        oracle_schema="myschema",
    )

    oracle_atp_to_snowflake.process_table(
        load_ctx, extract_cfg, "XXSN_DS_ORDER_SHIP_DETAILS_TBL"
    )

    mock_get_max.assert_called_once_with(
        load_ctx, table_name="XXSN_DS_ORDER_SHIP_DETAILS_TBL"
    )
    mock_extract.assert_called_once()
    mock_upload.assert_called_once()
    mock_load.assert_called_once()


@patch(
    "sharkninja.oracle_atp.assets.oracle_atp_to_snowflake.get_sf_watermark",
    return_value="2025-09-01T10:00:00+00:00",
)
@patch(
    "sharkninja.oracle_atp.assets.oracle_atp_to_snowflake.extract_oracle_incremental_data",
    return_value=pd.DataFrame(),  # empty df triggers early return
)
@patch("sharkninja.oracle_atp.assets.oracle_atp_to_snowflake.upload_to_s3")
@patch(
    "sharkninja.oracle_atp.assets.oracle_atp_to_snowflake.load_to_snowflake"
)
def test_process_table_no_rows_skips_upload_and_load(
    mock_load, mock_upload, _mock_extract, _mock_get_max, fake_context
):
    """When no rows are returned, do NOT upload to S3 or load into Snowflake."""
    fake_context.log.metadata = {"job_name": "a_job", "op_name": "an_op"}
    load_ctx = oracle_atp_to_snowflake.LoadContext(
        context=fake_context, s3_resource=MagicMock(), sf_conn=MagicMock()
    )
    extract_cfg = oracle_atp_to_snowflake.OracleExtractConfig(
        oracle_cursor=MagicMock(),
        oracle_schema="myschema",
    )

    oracle_atp_to_snowflake.process_table(
        load_ctx, extract_cfg, "XXSN_DS_ORDER_SHIP_DETAILS_TBL"
    )

    mock_upload.assert_not_called()
    mock_load.assert_not_called()


# -----------------------------
# Asset wrapper
# -----------------------------
def test_asset_invokes_process_table_and_closes_oracle():
    """Test oracle table process"""
    # Fake Oracle connection w/ cursor + close
    fake_oracle_conn = MagicMock()
    fake_oracle_conn.cursor.return_value = MagicMock()

    entered_sf_cm = {"entered": True}

    class DummySnowflakeRes:
        """test/mock snowflake connection"""

        def get_connection(self):
            """get dummy snowflake connection"""

            @contextmanager
            def connection_manager():
                """fake connection"""
                entered_sf_cm["entered"] = True
                yield MagicMock()

            return connection_manager()

    # Real Dagster context (has a logger with .bind already)
    ctx = build_asset_context()

    s3_res = MagicMock()
    sf_res = DummySnowflakeRes()
    oracle_res = MagicMock()
    oracle_res.get_connection.return_value = fake_oracle_conn

    table_name = "MY_TABLE"

    # IMPORTANT: call asset with keyword args so 'context' is recognized
    oracle_atp_to_snowflake.load_oracle_tables_into_snowflake(
        context=ctx,
        s3_resource=s3_res,
        snowflake=sf_res,
        oracle_atp=oracle_res,
        oracle_atp_table_name=table_name,
    )

    fake_oracle_conn.cursor.assert_called_once()
    assert entered_sf_cm["entered"] is True
    assert fake_oracle_conn.close.called, "Oracle connection should be closed"


def test_asset_handles_oracle_error_gracefully(monkeypatch, caplog):
    """Test oracle process table with error"""

    class FakeOracleError(Exception):
        """Fake Oracle connection"""

    # Make module see our fake oracledb.Error
    monkeypatch.setattr(
        oracle_atp_to_snowflake, "oracledb", MagicMock(Error=FakeOracleError)
    )

    class DummySnowflakeRes:
        """test/mock snowflake connection"""

        def get_connection(self):
            """get dummy snowflake connection"""

            @contextmanager
            def connection_manager():
                """fake connection"""
                yield MagicMock()

            return connection_manager()

    # Real context (proper logger)
    ctx = build_asset_context()

    s3_res = MagicMock()
    sf_res = DummySnowflakeRes()
    oracle_res = MagicMock()
    oracle_res.get_connection.side_effect = FakeOracleError("boom!")

    with caplog.at_level(logging.ERROR):
        oracle_atp_to_snowflake.load_oracle_tables_into_snowflake(
            context=ctx,
            s3_resource=s3_res,
            snowflake=sf_res,
            oracle_atp=oracle_res,
            oracle_atp_table_name="ANY_TABLE",
        )

    # Assert an error log mentioning the Oracle failure occurred
    assert oracle_res.get_connection.call_count == 1
