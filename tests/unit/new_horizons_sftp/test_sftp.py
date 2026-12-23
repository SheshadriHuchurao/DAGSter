"""Unit tests for the New Horizon Daily SFTP download retry logic.

These cover ``_sftp._download_with_retry``, which retries the download because
the upstream New Horizons exports can be briefly unavailable (still being
written or mid atomic-replace) when this pipeline opens them.
"""

import io
import logging
from typing import Any, Optional

import paramiko
import pytest

from sharkninja.new_horizons_sftp import _constants, _sftp

_LOGGER = logging.getLogger("nh-daily-sftp-test")
_DATA = b"ITEM_CODE\tORG_CODE\nX\tUS\n"

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_download_returns_bytes_when_first_attempt_succeeds() -> None:
    """An openable file is read in a single attempt."""
    resource: Any = _FakeResource([False])

    raw = _sftp._download_with_retry(resource, _constants.OPEN_PO, _LOGGER)

    assert raw == _DATA
    assert len(resource.clients) == 1
    assert resource.clients[0].open_calls == 1
    assert resource.clients[0].closed


def test_download_retries_until_open_succeeds() -> None:
    """A transient ``open`` failure is retried on a fresh connection."""
    resource: Any = _FakeResource([True, True, False])

    raw = _sftp._download_with_retry(resource, _constants.OPEN_PO, _LOGGER)

    assert raw == _DATA
    assert len(resource.clients) == 3
    assert all(client.closed for client in resource.clients)


def test_download_reraises_after_exhausting_attempts() -> None:
    """Persistent ``open`` failures surface as an ``OSError`` after retries."""
    resource: Any = _FakeResource([True] * _constants.SFTP_DOWNLOAD_ATTEMPTS)

    with pytest.raises(OSError):
        _sftp._download_with_retry(resource, _constants.OPEN_PO, _LOGGER)

    assert len(resource.clients) == _constants.SFTP_DOWNLOAD_ATTEMPTS
    assert all(client.closed for client in resource.clients)


def test_download_retries_when_server_drops_connection_mid_read(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The download retries when the session drops during ``read``."""
    monkeypatch.setattr(_sftp.time, "sleep", lambda _seconds: None)
    resource: Any = _FakeResource(
        [False, False], fail_read_sequence=[True, False]
    )

    with caplog.at_level(logging.INFO, logger=_LOGGER.name):
        raw = _sftp._download_with_retry(
            resource, _constants.PO_DETAILS, _LOGGER
        )

    assert raw == _DATA
    assert "SSHException: Server connection dropped" in caplog.text
    assert "succeeded on attempt 2 after SSHException" in caplog.text
    assert len(resource.clients) == 2
    assert all(client.closed for client in resource.clients)


def test_download_does_not_retry_rejected_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rejected login fails on the first attempt without a retry delay."""
    sleeps: list[float] = []
    monkeypatch.setattr(_sftp.time, "sleep", sleeps.append)
    resource: Any = _RejectingResource()

    with pytest.raises(paramiko.AuthenticationException):
        _sftp._download_with_retry(resource, _constants.OPEN_PO, _LOGGER)

    assert resource.calls == 1
    assert not sleeps


class _RejectingResource:
    """Fake resource whose connection rejects the configured credentials."""

    def __init__(self) -> None:
        self.calls = 0

    def get_client(self) -> None:
        """Raises the error paramiko gives for a rejected password."""
        self.calls += 1
        raise paramiko.AuthenticationException("Authentication failed.")


class _FakeRemoteFile:
    """Fake remote file returned by ``SFTPClient.open``."""

    def __init__(self, data: bytes, fail_read: bool = False) -> None:
        self._bio = io.BytesIO(data)
        self._fail_read = fail_read

    def read(self, *args: Any) -> bytes:
        """Reads from the in-memory backing store, or simulates a dropped session."""
        if self._fail_read:
            raise paramiko.SSHException("Server connection dropped: ")
        return self._bio.read(*args)

    def __enter__(self) -> "_FakeRemoteFile":
        return self

    def __exit__(self, *_a: object) -> None:
        return None


class _FakeSFTPClient:
    """Fake client that serves fixed bytes or fails ``open`` once."""

    def __init__(
        self, data: bytes, fail_open: bool = False, fail_read: bool = False
    ) -> None:
        self._data = data
        self._fail_open = fail_open
        self._fail_read = fail_read
        self.open_calls = 0
        self.closed = False

    def open(self, _path: str, _mode: str = "r") -> _FakeRemoteFile:
        """Returns a fake remote file, or raises to simulate a locked file."""
        self.open_calls += 1
        if self._fail_open:
            raise OSError("")
        return _FakeRemoteFile(self._data, self._fail_read)

    def close(self) -> None:
        """Marks the client closed."""
        self.closed = True


class _FakeResource:
    """Hands out one fake client per ``get_client`` call."""

    def __init__(
        self,
        fail_open_sequence: list[bool],
        fail_read_sequence: Optional[list[bool]] = None,
    ) -> None:
        self._fail_open_sequence = list(fail_open_sequence)
        self._fail_read_sequence = list(
            fail_read_sequence or [False] * len(fail_open_sequence)
        )
        self.clients: list[_FakeSFTPClient] = []

    def get_client(self) -> _FakeSFTPClient:
        """Returns the next fake client and records it."""
        client = _FakeSFTPClient(
            _DATA,
            self._fail_open_sequence.pop(0),
            self._fail_read_sequence.pop(0),
        )
        self.clients.append(client)
        return client
