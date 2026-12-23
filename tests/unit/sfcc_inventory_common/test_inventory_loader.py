"""Unit tests for the shared SFCC inventory loader."""

# pylint: disable=protected-access,too-few-public-methods

from __future__ import annotations

from typing import Any, Dict, List, cast

import botocore.exceptions as botocore_exceptions
import pandas as pd
import pytest
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

from dagster import AssetExecutionContext
from sharkninja.sfcc_inventory_common import inventory_loader


class _LogStub:
    """Captures log calls made by the loader under test."""

    def __init__(self) -> None:
        self.infos: List[str] = []
        self.errors: List[str] = []

    def info(self, message: str, *args: Any) -> None:
        """Records an info-level log call."""
        self.infos.append(message % args if args else message)

    def error(self, message: str, *args: Any) -> None:
        """Records an error-level log call."""
        self.errors.append(message % args if args else message)


class _ContextStub:
    """Minimal stand-in for ``AssetExecutionContext`` exposing only ``log``."""

    def __init__(self) -> None:
        self.log = _LogStub()


class _BodyStub:
    """Stub for the ``Body`` field of an S3 ``get_object`` response."""

    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def read(self) -> bytes:
        """Returns the in-memory payload."""
        return self._payload


class _S3ClientStub:
    """Stub S3 client returning a fixed payload from ``get_object``."""

    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    # pylint: disable=invalid-name
    def get_object(self, Bucket: str, Key: str) -> Dict[str, Any]:
        """Returns the configured payload regardless of bucket/key."""
        del Bucket, Key
        return {"Body": _BodyStub(self._payload)}

    # pylint: enable=invalid-name


class _S3ResourceStub:
    """Stub S3 resource that hands out a stub client."""

    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def get_client(self) -> _S3ClientStub:
        """Returns a stub S3 client."""
        return _S3ClientStub(self._payload)


class _CursorStub:
    """Stub Snowflake cursor that records executed SQL."""

    def __init__(self) -> None:
        self.executed: List[str] = []

    def execute(self, query: str) -> None:
        """Records the executed query."""
        self.executed.append(query)

    def __enter__(self) -> "_CursorStub":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None


class _ConnectionStub:
    """Stub Snowflake connection that exposes a single recording cursor."""

    def __init__(self) -> None:
        self.cursor_stub = _CursorStub()

    def cursor(self) -> _CursorStub:
        """Returns the underlying recording cursor."""
        return self.cursor_stub

    def __enter__(self) -> "_ConnectionStub":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None


class _SnowflakeResourceStub:
    """Stub Snowflake resource that returns a stub connection."""

    def __init__(self) -> None:
        self.connection = _ConnectionStub()

    def get_connection(self) -> _ConnectionStub:
        """Returns the stub connection."""
        return self.connection


def _build_spec(
    file_name: str = "file.csv",
    table_name: str = "TARGET_TABLE",
    add_loaded_at: bool = False,
) -> inventory_loader.RegionLoadSpec:
    """Returns a ``RegionLoadSpec`` populated with test defaults."""
    return inventory_loader.RegionLoadSpec(
        bucket_env_var="TEST_BUCKET_ENV",
        s3_prefix="prefix/path",
        file_name=file_name,
        schema_name="TEST_SCHEMA",
        table_name=table_name,
        add_loaded_at=add_loaded_at,
    )


def test_require_bucket_name_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """``_require_bucket_name`` raises when the env var is unset."""
    context_stub = _ContextStub()
    context = cast(AssetExecutionContext, context_stub)
    monkeypatch.delenv("TEST_BUCKET_ENV", raising=False)

    with pytest.raises(ValueError) as error:
        inventory_loader._require_bucket_name(context, "TEST_BUCKET_ENV")

    assert "TEST_BUCKET_ENV" in str(error.value)
    assert (
        context_stub.log.errors[-1]
        == "Environment variable 'TEST_BUCKET_ENV' is not set"
    )


def test_require_bucket_name_returns_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_require_bucket_name`` returns the env var value when set."""
    context_stub = _ContextStub()
    context = cast(AssetExecutionContext, context_stub)
    monkeypatch.setenv("TEST_BUCKET_ENV", "example-bucket")

    assert (
        inventory_loader._require_bucket_name(context, "TEST_BUCKET_ENV")
        == "example-bucket"
    )


def test_read_inventory_dataframe_captures_all_columns() -> None:
    """Every CSV column is captured as-is, with headers normalized."""
    payload = b"id,price,in_stock\n123,10.50,5\n456,,\n"
    context_stub = _ContextStub()
    context = cast(AssetExecutionContext, context_stub)

    dataframe = inventory_loader._read_inventory_dataframe(
        context=context,
        s3_resource=cast(s3.S3Resource, _S3ResourceStub(payload)),
        bucket_name="example-bucket",
        object_key="some/key.csv",
        add_loaded_at=False,
    )

    assert list(dataframe.columns) == ["ID", "PRICE", "IN_STOCK"]
    assert dataframe.loc[0, "ID"] == "123"
    assert dataframe.loc[1, "ID"] == "456"
    assert dataframe.loc[0, "PRICE"] == "10.50"
    assert dataframe.loc[1, "PRICE"] == ""
    assert dataframe.loc[0, "IN_STOCK"] == "5"


def test_read_inventory_dataframe_captures_current_date_time() -> None:
    """The hyphenated ``current-date-time`` header lands in the frame."""
    payload = b"id,current-date-time\n123,2026-07-06T12:00:00\n"
    context = cast(AssetExecutionContext, _ContextStub())

    dataframe = inventory_loader._read_inventory_dataframe(
        context=context,
        s3_resource=cast(s3.S3Resource, _S3ResourceStub(payload)),
        bucket_name="example-bucket",
        object_key="some/key.csv",
        add_loaded_at=False,
    )

    assert "CURRENT_DATE_TIME" in dataframe.columns
    assert dataframe.loc[0, "CURRENT_DATE_TIME"] == "2026-07-06T12:00:00"


def test_read_inventory_dataframe_adds_loaded_at_when_requested() -> None:
    """The ``_LOADED_AT`` column is populated only when requested."""
    payload = b"id\n123\n"
    context = cast(AssetExecutionContext, _ContextStub())

    dataframe = inventory_loader._read_inventory_dataframe(
        context=context,
        s3_resource=cast(s3.S3Resource, _S3ResourceStub(payload)),
        bucket_name="example-bucket",
        object_key="some/key.csv",
        add_loaded_at=True,
    )

    assert "_LOADED_AT" in dataframe.columns
    assert dataframe["_LOADED_AT"].notna().all()


def test_read_inventory_dataframe_missing_object() -> None:
    """A ``NoSuchKey`` S3 error becomes a ``FileNotFoundError``."""
    context_stub = _ContextStub()
    context = cast(AssetExecutionContext, context_stub)
    bucket_name = "missing-bucket"
    object_key = "missing/path.csv"

    client_error = botocore_exceptions.ClientError(
        {"Error": {"Code": "NoSuchKey"}}, "GetObject"
    )

    class _FailingClientStub:
        """Stub S3 client that always raises ``NoSuchKey``."""

        # pylint: disable=invalid-name
        def get_object(self, Bucket: str, Key: str) -> Dict[str, Any]:
            """Asserts the lookup arguments and raises ``NoSuchKey``."""
            assert Bucket == bucket_name
            assert Key == object_key
            raise client_error

        # pylint: enable=invalid-name

    class _FailingResourceStub:
        """Stub S3 resource that returns a failing client."""

        def get_client(self) -> _FailingClientStub:
            """Returns the failing client stub."""
            return _FailingClientStub()

    with pytest.raises(FileNotFoundError) as error:
        inventory_loader._read_inventory_dataframe(
            context,
            cast(s3.S3Resource, _FailingResourceStub()),
            bucket_name,
            object_key,
            add_loaded_at=False,
        )

    expected_message = f"S3 object not found: s3://{bucket_name}/{object_key}"
    assert str(error.value) == expected_message
    assert context_stub.log.errors[-1] == expected_message


def test_build_enforce_loaded_at_statement() -> None:
    """The audit column is promoted to ``NOT NULL`` after the reload."""
    statement = inventory_loader._build_enforce_loaded_at_statement(
        _build_spec(add_loaded_at=True)
    )

    assert statement == (
        'ALTER TABLE "TEST_SCHEMA"."TARGET_TABLE" '
        'MODIFY COLUMN "_LOADED_AT" SET NOT NULL'
    )


def test_replace_table_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """``_replace_table`` ensures the schema then replaces the table."""
    context_stub = _ContextStub()
    context = cast(AssetExecutionContext, context_stub)
    dataframe = pd.DataFrame({"ID": ["1"], "PRICE": ["1.25"]})
    snowflake_stub = _SnowflakeResourceStub()
    snowflake = cast(SnowflakeResource, snowflake_stub)
    spec = _build_spec()

    write_calls: List[Dict[str, Any]] = []

    def _fake_write_pandas(**kwargs: Any) -> tuple[bool, int, int, None]:
        """Stub for ``write_pandas`` that records its keyword arguments."""
        write_calls.append(kwargs)
        return True, 2, 10, None

    monkeypatch.setattr(inventory_loader, "write_pandas", _fake_write_pandas)

    inventory_loader._replace_table(context, snowflake, dataframe, spec)

    assert snowflake_stub.connection.cursor_stub.executed == [
        'CREATE SCHEMA IF NOT EXISTS "TEST_SCHEMA"'
    ]
    assert write_calls[0]["table_name"] == "TARGET_TABLE"
    assert write_calls[0]["schema"] == "TEST_SCHEMA"
    assert write_calls[0]["auto_create_table"] is True
    assert write_calls[0]["overwrite"] is True
    assert write_calls[0]["quote_identifiers"] is False
    assert "Inserted 10 rows across 2 chunk(s)" in context_stub.log.infos[-1]


def test_replace_table_promotes_loaded_at_not_null(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After a successful reload ``_LOADED_AT`` is set back to ``NOT NULL``."""
    context = cast(AssetExecutionContext, _ContextStub())
    dataframe = pd.DataFrame({"ID": ["1"]})
    snowflake_stub = _SnowflakeResourceStub()
    snowflake = cast(SnowflakeResource, snowflake_stub)
    spec = _build_spec(add_loaded_at=True)

    monkeypatch.setattr(
        inventory_loader,
        "write_pandas",
        lambda **_: (True, 1, 1, None),
    )

    inventory_loader._replace_table(context, snowflake, dataframe, spec)

    assert snowflake_stub.connection.cursor_stub.executed == [
        'CREATE SCHEMA IF NOT EXISTS "TEST_SCHEMA"',
        'ALTER TABLE "TEST_SCHEMA"."TARGET_TABLE" '
        'MODIFY COLUMN "_LOADED_AT" SET NOT NULL',
    ]


def test_replace_table_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed ``write_pandas`` surfaces as a ``RuntimeError``."""
    context_stub = _ContextStub()
    context = cast(AssetExecutionContext, context_stub)
    snowflake = cast(SnowflakeResource, _SnowflakeResourceStub())
    dataframe = pd.DataFrame()

    def _failing_write_pandas(**_: Any) -> tuple[bool, int, int, None]:
        """Stub for ``write_pandas`` that simulates a load failure."""
        return False, 0, 0, None

    monkeypatch.setattr(
        inventory_loader, "write_pandas", _failing_write_pandas
    )

    with pytest.raises(RuntimeError):
        inventory_loader._replace_table(
            context, snowflake, dataframe, _build_spec()
        )

    assert context_stub.log.errors[-1].startswith("write_pandas failed")


def test_load_region_inventory_uses_prefixed_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``load_region_inventory`` derives the S3 key from prefix + file name."""
    context = cast(AssetExecutionContext, _ContextStub())
    s3_resource = cast(s3.S3Resource, _S3ResourceStub(b""))
    snowflake = cast(SnowflakeResource, _SnowflakeResourceStub())
    spec = _build_spec(file_name="region.csv", table_name="REGION_TABLE")
    expected_bucket = "expected-bucket"
    expected_key = f"{spec.s3_prefix}/{spec.file_name}"

    monkeypatch.setattr(
        inventory_loader,
        "_require_bucket_name",
        lambda _ctx, _env: expected_bucket,
    )

    read_calls: List[Dict[str, Any]] = []
    replace_calls: List[Dict[str, Any]] = []

    def _fake_read(
        loader_context: AssetExecutionContext,
        loader_s3: s3.S3Resource,
        bucket_name: str,
        object_key: str,
        add_loaded_at: bool,
    ) -> pd.DataFrame:
        """Stub for ``_read_inventory_dataframe`` capturing arguments."""
        del loader_context, loader_s3
        read_calls.append(
            {
                "bucket": bucket_name,
                "key": object_key,
                "add_loaded_at": add_loaded_at,
            }
        )
        return pd.DataFrame()

    def _fake_replace(
        _ctx: Any, _sf: Any, _df: pd.DataFrame, loader_spec: Any
    ) -> None:
        """Stub for ``_replace_table`` capturing the spec."""
        replace_calls.append({"spec": loader_spec})

    monkeypatch.setattr(
        inventory_loader, "_read_inventory_dataframe", _fake_read
    )
    monkeypatch.setattr(inventory_loader, "_replace_table", _fake_replace)

    inventory_loader.load_region_inventory(
        context, s3_resource, snowflake, spec
    )

    assert read_calls == [
        {
            "bucket": expected_bucket,
            "key": expected_key,
            "add_loaded_at": False,
        }
    ]
    assert replace_calls == [{"spec": spec}]
