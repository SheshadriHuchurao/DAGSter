"""Unit tests for sharkninja.common.chrome_browser."""

import io
import zipfile
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Protocol, cast

import pytest

import sharkninja.common.chrome_browser as chrome_browser_mod
from dagster import AssetExecutionContext


# mypy: disable-error-code=annotation-unchecked
def _noop(*_args, **_kwargs) -> None:
    """Do nothing and return None."""
    return None


def _make_ctx() -> AssetExecutionContext:
    """Create a minimal Dagster-like context with a log.info callable."""
    return cast(
        AssetExecutionContext, SimpleNamespace(log=SimpleNamespace(info=_noop))
    )


def _build_driver_zip_bytes() -> bytes:
    """Create an in-memory chromedriver zip with the expected internal paths."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("chromedriver-linux64/chromedriver", "fake-binary")
    return buf.getvalue()


def test_get_chrome_driver_downloads_unzips_and_returns_path(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    """Verify get_chrome_driver downloads zip, extracts, chmods, and returns driver path."""
    ctx = _make_ctx()

    def _mkdtemp() -> str:
        """Return a deterministic temp directory for tests."""
        return str(tmp_path)

    monkeypatch.setattr(
        chrome_browser_mod.tempfile, "mkdtemp", _mkdtemp, raising=False
    )

    zip_bytes = _build_driver_zip_bytes()

    class _FakeS3:  # pylint: disable=too-few-public-methods
        """Fake S3 client that writes a prepared zip payload to the requested destination."""

        def download_file(self, _bucket, _key, dest):
            """Write the prepared zip payload to the requested destination."""
            Path(dest).write_bytes(zip_bytes)

    def _fake_boto3_client(service, **_kwargs) -> Any:
        """Return a fake S3 client for boto3.client('s3')."""
        assert service == "s3"
        return _FakeS3()

    monkeypatch.setattr(
        chrome_browser_mod.boto3, "client", _fake_boto3_client, raising=False
    )

    chmod_calls: list[tuple[Path, int]] = []
    _real_chmod = Path.chmod

    def _chmod_spy(self: Path, mode: int) -> None:
        """Record chmod calls and delegate to the real Path.chmod implementation."""
        chmod_calls.append((Path(self), mode))
        _real_chmod(self, mode)

    monkeypatch.setattr(
        chrome_browser_mod.Path, "chmod", _chmod_spy, raising=False
    )

    resource = chrome_browser_mod.ChromeBrowserResource(
        aws_access_key="AKIA_TEST",
        aws_secret="SECRET_TEST",
        aws_bucket="bucket-test",
    )

    out = resource.get_chrome_driver(ctx)

    expected = tmp_path / "chromedriver-linux64" / "chromedriver"
    assert Path(out) == expected
    assert expected.exists()
    assert (expected, 0o755) in chmod_calls


def test_get_chrome_driver_calls_s3_download_with_expected_key(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    """Verify get_chrome_driver uses the expected S3 key and destination filename."""
    ctx = _make_ctx()

    def _mkdtemp() -> str:
        """Return a deterministic temp directory for tests."""
        return str(tmp_path)

    monkeypatch.setattr(
        chrome_browser_mod.tempfile, "mkdtemp", _mkdtemp, raising=False
    )

    zip_bytes = _build_driver_zip_bytes()
    calls: list[tuple[str, str, str]] = []

    class _FakeS3:  # pylint: disable=too-few-public-methods
        """Fake S3 client that records download calls and writes zip bytes to dest."""

        def download_file(self, bucket, key, dest):
            """Record call arguments and write the prepared zip payload to dest."""
            calls.append((bucket, key, dest))
            Path(dest).write_bytes(zip_bytes)

    def _fake_boto3_client(service, **_kwargs) -> Any:
        """Return a fake S3 client for boto3.client('s3')."""
        assert service == "s3"
        return _FakeS3()

    monkeypatch.setattr(
        chrome_browser_mod.boto3, "client", _fake_boto3_client, raising=False
    )

    resource = chrome_browser_mod.ChromeBrowserResource(
        aws_access_key="AKIA_TEST",
        aws_secret="SECRET_TEST",
        aws_bucket="bucket-test",
    )

    resource.get_chrome_driver(ctx)

    bucket, key, dest = calls[0]
    assert bucket == "bucket-test"
    assert key == "chrome_driver/chromedriver-linux64.zip"
    assert dest.endswith("chromedriver-linux64.zip")


class _ChromeOptionsLike(Protocol):  # pylint: disable=too-few-public-methods
    """Protocol for the subset of Options used by assertions in this test."""

    args: list[str]


def test_build_chrome_constructs_driver_with_expected_options(
    monkeypatch: pytest.MonkeyPatch,
):
    """Verify build_chrome configures options and calls webdriver.Chrome with Service."""
    ctx = _make_ctx()

    class _FakeOptions:  # pylint: disable=too-few-public-methods
        """Capture chrome options configured by build_chrome."""

        def __init__(self):
            """Initialize option capture fields."""
            self.binary_location = None
            self.args: list[str] = []
            self.experimental: dict[str, object] = {}

        def add_argument(self, arg):
            """Record a chrome argument."""
            self.args.append(arg)

        def add_experimental_option(self, name, value):
            """Record an experimental option."""
            self.experimental[name] = value

    monkeypatch.setattr(
        chrome_browser_mod, "Options", _FakeOptions, raising=False
    )

    service_paths: list[str] = []

    class _FakeService:  # pylint: disable=too-few-public-methods
        """Capture webdriver Service path passed by build_chrome."""

        def __init__(self, path):
            """Record the service executable path."""
            service_paths.append(path)

    monkeypatch.setattr(
        chrome_browser_mod, "Service", _FakeService, raising=False
    )

    fake_driver = SimpleNamespace()
    chrome_calls: list[tuple[Any, _ChromeOptionsLike]] = []

    def _fake_webdriver_chrome(
        *, service: Any, options: _ChromeOptionsLike
    ) -> Any:
        """Return a fake driver while capturing service/options used."""
        chrome_calls.append((service, options))
        return fake_driver

    monkeypatch.setattr(
        chrome_browser_mod.webdriver,
        "Chrome",
        _fake_webdriver_chrome,
        raising=False,
    )

    def _exists(_p: str) -> bool:
        """Pretend required binaries exist."""
        return True

    monkeypatch.setattr(
        chrome_browser_mod.os.path, "exists", _exists, raising=False
    )

    resource = chrome_browser_mod.ChromeBrowserResource(
        aws_access_key="AKIA_TEST",
        aws_secret="SECRET_TEST",
        aws_bucket="bucket-test",
    )

    out = resource.build_chrome(ctx)

    assert out is fake_driver
    assert service_paths == ["/usr/local/bin/chromedriver"]
    assert chrome_calls, "Expected webdriver.Chrome to be called"
    assert "--headless=new" in chrome_calls[0][1].args
