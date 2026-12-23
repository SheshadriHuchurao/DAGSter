"""Shared fakes/fixtures for the New Horizons Daily unit tests.

The rewritten pipeline injects three resources (SFTP, S3, Snowflake); these
fakes record the calls so each test can assert the SFTP -> S3 -> Snowflake flow
without touching a real server. They are exposed as fixtures so the test
modules do not import from conftest directly.
"""

import contextlib
import io
import logging
import time
from typing import Any, Callable, Iterator

import pytest


class _FakeRemoteFile:
    """Fake remote file returned by ``SFTPClient.open``."""

    def __init__(self, data: bytes) -> None:
        self._bio = io.BytesIO(data)

    def read(self, *args: Any) -> bytes:
        """Reads from the in-memory backing store."""
        return self._bio.read(*args)

    def __enter__(self) -> "_FakeRemoteFile":
        return self

    def __exit__(self, *_a: object) -> None:
        return None


class _FakeSFTPClient:
    """Serves fixed bytes for any requested path."""

    def __init__(self, data: bytes) -> None:
        self._data = data
        self.closed = False

    def open(self, _path: str, _mode: str = "r") -> _FakeRemoteFile:
        """Returns a fake remote file for any path."""
        return _FakeRemoteFile(self._data)

    def close(self) -> None:
        """Marks the client closed."""
        self.closed = True


class FakeSFTPResource:
    """Stand-in for ``sharkninja.common.sftp.Resource``."""

    def __init__(self, data: bytes) -> None:
        self._data = data

    def get_client(self) -> _FakeSFTPClient:
        """Returns a fake SFTP client."""
        return _FakeSFTPClient(self._data)


class _FakeS3Client:
    """Records ``put_object`` calls."""

    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    def put_object(self, **kwargs: Any) -> None:
        """Records one upload."""
        self.puts.append(kwargs)


class FakeS3Resource:
    """Stand-in for ``dagster_aws.s3.S3Resource``."""

    def __init__(self) -> None:
        self.client = _FakeS3Client()

    def get_client(self) -> _FakeS3Client:
        """Returns the recording fake S3 client."""
        return self.client


class _FakeCursor:
    """Records executed statements."""

    def __init__(self, connection: "FakeConnection") -> None:
        self._connection = connection

    def execute(self, sql: str) -> None:
        """Records one executed statement."""
        self._connection.executed.append(sql)

    def close(self) -> None:
        """No-op close."""


class FakeConnection:
    """Records cursor statements and streamed SQL scripts."""

    def __init__(self) -> None:
        self.executed: list[str] = []
        self.streamed: list[str] = []

    def cursor(self) -> _FakeCursor:
        """Returns a recording fake cursor."""
        return _FakeCursor(self)

    def execute_stream(self, stream: io.StringIO) -> list[Any]:
        """Records a streamed SQL script and returns no cursors."""
        self.streamed.append(stream.read())
        return []


class FakeSnowflakeResource:
    """Stand-in for ``dagster_snowflake.SnowflakeResource``."""

    def __init__(self) -> None:
        self.connection = FakeConnection()

    @contextlib.contextmanager
    def get_connection(self) -> Iterator[FakeConnection]:
        """Yields the recording fake connection."""
        yield self.connection


# pylint: disable=too-few-public-methods
class FakeContext:
    """Minimal Dagster asset execution context."""

    def __init__(self) -> None:
        self.log = logging.getLogger("nh-daily-test")
        self.run_id = "test-run-id"


# pylint: enable=too-few-public-methods


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    """Makes retry and stability sleeps instant so tests do not block."""
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)


@pytest.fixture(autouse=True)
def _aws_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Provide the DAGSTER_AWS_* env vars the stage creation reads."""
    monkeypatch.setenv("DAGSTER_AWS_BUCKET", "test-bucket")
    monkeypatch.setenv("DAGSTER_AWS_ACCESS_KEY_ID", "test-key")
    monkeypatch.setenv("DAGSTER_AWS_SECRET_ACCESS_KEY", "test-secret")


@pytest.fixture
def make_sftp() -> Callable[[bytes], FakeSFTPResource]:
    """Factory returning a fake SFTP resource serving the given bytes."""
    return FakeSFTPResource


@pytest.fixture
def s3_resource() -> FakeS3Resource:
    """A fake S3 resource that records uploads."""
    return FakeS3Resource()


@pytest.fixture
def snowflake_resource() -> FakeSnowflakeResource:
    """A fake Snowflake resource that records executed SQL."""
    return FakeSnowflakeResource()


@pytest.fixture
def asset_context() -> FakeContext:
    """A minimal asset execution context."""
    return FakeContext()
