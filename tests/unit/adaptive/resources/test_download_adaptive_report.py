"""Unit tests for sharkninja.adaptive.resources.download_adaptive_report."""

from __future__ import annotations

import importlib
import os
import time
from pathlib import Path
from types import SimpleNamespace

import pendulum as pdl
import pytest


# pylint: disable=protected-access
def _no_sleep(*_args, **_kwargs) -> None:
    """No-op replacement for time.sleep in unit tests."""
    return None


def _tmp_path_router(tmp_path: Path):
    """Create a router function mapping '/tmp' to pytest tmp_path."""

    def _router(p: str) -> Path:
        """Route '/tmp' to tmp_path while keeping normal Path behavior."""
        return tmp_path if p == "/tmp" else Path(p)

    return _router


def _boom_client(*_args, **_kwargs):
    """Raise an exception to simulate boto3 client creation failure."""
    raise Exception("boom")  # noqa: TRY002


def _write_png(p: str) -> bool:
    """Write a dummy png marker file and return True."""
    Path(p).write_text("png", encoding="utf-8")
    return True


def _return_true(*_args, **_kwargs) -> bool:
    """Return True for mocks that expect a truthy callable."""
    return True


def _noop(*_args, **_kwargs) -> None:
    """Do nothing and return None."""
    return None


def _append_key(sent: dict):
    """Return a send_keys callable that appends keys into sent['keys']."""  # noqa: D401

    def _send_keys(k) -> None:
        """Append provided key into the shared sent['keys'] list."""
        sent["keys"].append(k)

    return _send_keys


def _warn_collector(warnings: list):
    """Return a warning logger that appends messages to the provided list."""

    def _warn(msg) -> None:
        """Append a warning message to the shared list."""
        warnings.append(msg)

    return _warn


@pytest.fixture(name="dl")
def dl_fixture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Provide (module, download_dir) and patch DOWNLOAD_DIR to a temp path."""
    module = importlib.import_module(
        "sharkninja.adaptive.resources.download_adaptive_report"
    )
    monkeypatch.setattr(
        module.adaptive_const, "DOWNLOAD_DIR", tmp_path, raising=False
    )
    return module, tmp_path


def test_ensure_env_raises_when_missing(dl, monkeypatch: pytest.MonkeyPatch):
    """Verify _ensure_env raises RuntimeError when required env globals are missing."""
    module, _download_dir = dl

    monkeypatch.setattr(module, "ADAPTIVE_URL", None, raising=False)
    monkeypatch.setattr(module, "USERNAME", None, raising=False)
    monkeypatch.setattr(module, "PASSWORD", None, raising=False)

    with pytest.raises(RuntimeError) as exc:
        module._ensure_env()  # pylint: disable=protected-access
    assert "ADAPTIVE_URL" in str(exc.value)
    assert "ADAPTIVE_USERNAME" in str(exc.value)
    assert "ADAPTIVE_PASSWORD" in str(exc.value)


def test_ensure_env_returns_values(dl, monkeypatch: pytest.MonkeyPatch):
    """Verify _ensure_env returns (url, username, password) when globals are populated."""
    module, _download_dir = dl

    monkeypatch.setattr(
        module, "ADAPTIVE_URL", "https://example.test/adaptive", raising=False
    )
    monkeypatch.setattr(module, "USERNAME", "u", raising=False)
    monkeypatch.setattr(module, "PASSWORD", "p", raising=False)

    url, user, pw = module._ensure_env()  # pylint: disable=protected-access
    assert url == "https://example.test/adaptive"
    assert user == "u"
    assert pw == "p"


def test_forecast_value_helpers_format_month_and_year(dl):
    """Verify forecast helpers return stable month/year labels."""
    module, _download_dir = dl

    # Pick a mid-month date where logic is straightforward
    dt = pdl.datetime(2025, 3, 20, tz="UTC")

    prev = module.previous_month_forecast_value(dt)
    curr = module.current_month_forecast_value(dt)

    # 3/20 -> prev = Feb 2025, curr = Mar 2025 (in US/Eastern too)
    assert prev == "2025 February Forecast"
    assert curr == "2025 March Forecast"


def test_delete_existing_report_file_deletes_when_exists(
    dl, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    """Verify delete_existing_report_file removes the target file when it exists."""
    module, _download_dir = dl

    expected_filename = "Adj__OpEx_Comparison_Retrieve_(By_Month_&_Geo).xlsx"
    fake_download_dir = tmp_path / "dl"
    fake_download_dir.mkdir(parents=True, exist_ok=True)
    target = fake_download_dir / expected_filename
    target.write_text("old", encoding="utf-8")
    assert target.exists()

    monkeypatch.setattr(
        module.adaptive_const, "DOWNLOAD_DIR", fake_download_dir, raising=False
    )

    module.delete_existing_report_file()
    assert not target.exists()


def test_delete_existing_report_file_noop_when_missing(
    dl, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    """Verify delete_existing_report_file is a no-op when the target file is missing."""
    module, _download_dir = dl

    fake_download_dir = tmp_path / "dl"
    fake_download_dir.mkdir(parents=True, exist_ok=True)

    monkeypatch.setattr(
        module.adaptive_const, "DOWNLOAD_DIR", fake_download_dir, raising=False
    )

    module.delete_existing_report_file()  # should not raise


def test_delete_existing_report_file_handles_remove_error(
    dl, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    """Verify delete_existing_report_file swallows os.remove errors without raising."""
    module, _download_dir = dl

    expected_filename = "Adj__OpEx_Comparison_Retrieve_(By_Month_&_Geo).xlsx"
    fake_download_dir = tmp_path / "dl"
    fake_download_dir.mkdir(parents=True, exist_ok=True)
    target = fake_download_dir / expected_filename
    target.write_text("old", encoding="utf-8")
    assert target.exists()

    monkeypatch.setattr(
        module.adaptive_const, "DOWNLOAD_DIR", fake_download_dir, raising=False
    )

    def _boom(_p):
        raise OSError("nope")  # noqa: TRY003

    monkeypatch.setattr(module.os, "remove", _boom, raising=False)

    module.delete_existing_report_file()
    assert target.exists()


def test_check_for_latest_file_returns_none_when_empty(dl, tmp_path: Path):
    """Verify check_for_latest_file returns None when the directory is empty."""
    module, _download_dir = dl
    assert module.check_for_latest_file(tmp_path) is None


def test_check_for_latest_file_picks_most_recent(dl, tmp_path: Path):
    """Verify check_for_latest_file returns the most recently modified file."""
    module, _download_dir = dl

    a = tmp_path / "a.txt"
    b = tmp_path / "b.txt"
    a.write_text("a", encoding="utf-8")
    time.sleep(0.01)
    b.write_text("b", encoding="utf-8")

    latest = module.check_for_latest_file(tmp_path)
    assert latest is not None
    assert latest.name == "b.txt"


def test_download_report_file_returns_when_finished_file_appears(
    dl, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    """Verify download_report_file returns a new completed file before timing out."""
    module, _download_dir = dl
    monkeypatch.setattr(module.time, "sleep", _no_sleep, raising=False)

    baseline = tmp_path / "old.xlsx"
    baseline.write_text("old", encoding="utf-8")
    os.utime(baseline, (time.time() - 10, time.time() - 10))

    def _return_baseline(_download_dir: Path, _context=None) -> Path:
        return baseline

    monkeypatch.setattr(
        module, "check_for_latest_file", _return_baseline, raising=False
    )

    downloaded = tmp_path / "new.xlsx"
    downloaded.write_text("new", encoding="utf-8")
    os.utime(downloaded, (time.time() + 5, time.time() + 5))

    assert not downloaded.with_suffix(
        downloaded.suffix + ".crdownload"
    ).exists()

    ctx = SimpleNamespace(log=SimpleNamespace(info=_noop))
    out = module.download_report_file(tmp_path, context=ctx, timeout=2)
    assert out == downloaded


def test_download_report_file_times_out(
    dl, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    """Verify download_report_file raises TimeoutError when no completed file appears."""
    module, _download_dir = dl
    monkeypatch.setattr(module.time, "sleep", _no_sleep, raising=False)

    t = {"now": 0.0}

    def _fake_time():
        t["now"] += 10.0
        return t["now"]

    monkeypatch.setattr(module.time, "time", _fake_time, raising=False)

    ctx = SimpleNamespace(log=SimpleNamespace(info=_noop))
    with pytest.raises(TimeoutError):
        module.download_report_file(tmp_path, context=ctx, timeout=5)


def test_click_run_report_uses_primary_locator(
    dl, monkeypatch: pytest.MonkeyPatch
):
    """Verify click_run_report clicks the primary Run Report button locator."""
    module, _download_dir = dl

    monkeypatch.setattr(module.time, "sleep", _no_sleep, raising=False)
    monkeypatch.setattr(
        module, "_capture_debug_page_to_s3", _noop, raising=False
    )

    ctx = SimpleNamespace(log=SimpleNamespace(info=_noop))
    fake_btn = SimpleNamespace(clicked=False)
    fake_btn.click = lambda: setattr(fake_btn, "clicked", True)

    class _Wait:
        """class wait mock"""

        def until(self, _cond):
            """mock until"""
            return fake_btn

    driver = SimpleNamespace()
    chrome_driver = SimpleNamespace()
    module.click_run_report(driver, _Wait(), chrome_driver, ctx)
    assert fake_btn.clicked is True


def test_click_run_report_falls_back_on_exception(dl):
    """Verify click_run_report uses fallback locator when the primary lookup fails."""
    module, _download_dir = dl

    ctx = SimpleNamespace(log=SimpleNamespace(info=_noop))
    fake_btn = SimpleNamespace(clicked=False)
    fake_btn.click = lambda: setattr(fake_btn, "clicked", True)

    class _Wait:
        """mock wait"""

        def __init__(self):
            """mock init"""
            self.calls = 0

        def until(self, _cond):
            """mock until"""
            self.calls += 1
            if self.calls == 1:
                raise Exception("primary locator failed")  # noqa: TRY002
            return fake_btn

    driver = SimpleNamespace()
    chrome_driver = SimpleNamespace()
    module.click_run_report(driver, _Wait(), chrome_driver, ctx)
    assert fake_btn.clicked is True


def test_select_version_combo_happy_path(dl):
    """Verify select_version_combo interacts with combo, search box, and row selection."""
    module, _download_dir = dl

    ctx = SimpleNamespace(log=SimpleNamespace(info=_noop, warning=_noop))
    clicked = {"combo": 0, "row": 0}
    sent = {"keys": []}

    combo_btn = SimpleNamespace(
        click=lambda: clicked.__setitem__("combo", clicked["combo"] + 1)
    )
    search_box = SimpleNamespace(clear=_noop, send_keys=_append_key(sent))
    row = SimpleNamespace()

    driver = SimpleNamespace(
        execute_script=lambda *_a, **_k: clicked.__setitem__(
            "row", clicked["row"] + 1
        )
    )

    class _Wait:
        """mock wait class"""

        def __init__(self):
            """mock init"""
            self.n = 0

        def until(self, _cond):
            """mock until"""
            self.n += 1
            if self.n == 1:
                return combo_btn
            if self.n == 2:
                return search_box
            return row

    module.select_version_combo(
        driver, _Wait(), "2025 March Forecast", "Version 1", ctx
    )
    assert clicked["combo"] == 1
    assert len(sent["keys"]) >= 2
    assert clicked["row"] >= 1


def test_select_version_combo_retries_on_stale_element(dl):
    """Verify select_version_combo retries when StaleElementReferenceException is raised."""
    module, _download_dir = dl

    StaleElementReferenceException = (
        module.StaleElementReferenceException  # pylint: disable=invalid-name
    )

    warnings: list[str] = []
    ctx = SimpleNamespace(
        log=SimpleNamespace(info=_noop, warning=_warn_collector(warnings))
    )
    clicked = {"combo": 0, "row": 0}
    sent = {"keys": []}

    combo_btn = SimpleNamespace(
        click=lambda: clicked.__setitem__("combo", clicked["combo"] + 1)
    )
    search_box = SimpleNamespace(clear=_noop, send_keys=_append_key(sent))
    row = SimpleNamespace()

    # execute_script increments row counter
    driver = SimpleNamespace(
        execute_script=lambda *_a, **_k: clicked.__setitem__(
            "row", clicked["row"] + 1
        )
    )

    class _Wait:
        """Mock wait that raises StaleElementReferenceException on the first row lookup."""

        def __init__(self):
            """mock init"""
            self.n = 0
            self.row_calls = 0

        def until(self, _cond):
            """mock until"""
            self.n += 1
            if self.n == 1:
                return combo_btn
            if self.n == 2:
                return search_box
            # First row lookup raises; second succeeds
            self.row_calls += 1
            if self.row_calls == 1:
                raise StaleElementReferenceException("stale")
            return row

    module.select_version_combo(
        driver, _Wait(), "2025 March Forecast", "Version 1", ctx
    )
    assert clicked["combo"] == 1
    assert clicked["row"] >= 1
    assert len(warnings) == 1
    assert "retrying" in warnings[0]


def test_select_version_combo_reraises_after_max_retries(dl):
    """Verify select_version_combo re-raises StaleElementReferenceException after 3 failed attempts."""
    module, _download_dir = dl

    StaleElementReferenceException = (
        module.StaleElementReferenceException  # pylint: disable=invalid-name
    )

    warnings: list[str] = []
    ctx = SimpleNamespace(
        log=SimpleNamespace(info=_noop, warning=_warn_collector(warnings))
    )
    sent = {"keys": []}

    combo_btn = SimpleNamespace(click=_noop)
    search_box = SimpleNamespace(clear=_noop, send_keys=_append_key(sent))
    driver = SimpleNamespace(execute_script=_noop)

    class _Wait:
        """Mock wait that always raises StaleElementReferenceException on row lookup."""

        def __init__(self):
            """mock init"""
            self.n = 0

        def until(self, _cond):
            """mock until"""
            self.n += 1
            if self.n == 1:
                return combo_btn
            if self.n == 2:
                return search_box
            raise StaleElementReferenceException("always stale")

    with pytest.raises(StaleElementReferenceException):
        module.select_version_combo(
            driver, _Wait(), "2025 March Forecast", "Version 1", ctx
        )
    # Two warnings (attempts 1 and 2) before the third attempt re-raises
    assert len(warnings) == 2


def test_select_level_combo_happy_path(dl):
    """Verify select_level_combo selects the expected row option from the dropdown."""
    module, _download_dir = dl

    ctx = SimpleNamespace(log=SimpleNamespace(info=_noop))
    clicked = {"combo": 0, "row": 0}

    combo_btn = SimpleNamespace(
        click=lambda: clicked.__setitem__("combo", clicked["combo"] + 1)
    )
    data_row = SimpleNamespace(
        click=lambda: clicked.__setitem__("row", clicked["row"] + 1)
    )

    class _Wait:
        """mock wait"""

        def __init__(self):
            """mock init"""
            self.n = 0

        def until(self, _cond):
            """mock untill"""
            self.n += 1
            if self.n == 1:
                return combo_btn
            if self.n == 2:
                return True
            return data_row

    module.select_level_combo(
        _Wait(),
        option_text="2026 January Forecast",
        label_text="Level Combo",
        context=ctx,
    )
    assert clicked["combo"] == 1
    assert clicked["row"] == 1


def test_capture_debug_page_to_s3_uploads_files(
    dl, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    """Verify _capture_debug_page_to_s3 uploads both screenshot and HTML to S3."""
    module, _download_dir = dl

    ctx = SimpleNamespace(log=SimpleNamespace(info=_noop, warning=_noop))

    monkeypatch.setattr(
        module, "Path", _tmp_path_router(tmp_path), raising=False
    )

    uploads = []

    class _FakeS3:
        """mock fake s3"""

        def upload_file(self, local, bucket, key):
            """mock unpoad file"""
            uploads.append((local, bucket, key))

    def _fake_boto3_client(_svc, **_kwargs):
        """mock boto3 client"""
        assert _svc == "s3"
        return _FakeS3()

    monkeypatch.setattr(
        module.boto3, "client", _fake_boto3_client, raising=False
    )

    driver = SimpleNamespace(page_source="<html/>", save_screenshot=_write_png)

    chrome_driver = SimpleNamespace(
        aws_access_key="AKIA_TEST",
        aws_secret="SECRET_TEST",
        aws_bucket="bucket-test",
    )
    chrome_driver.aws_secret = "SECRET_TEST"  # module uses aws_secret

    module._capture_debug_page_to_s3(
        driver, ctx, chrome_driver, label="unit_test"
    )  # pylint: disable=protected-access

    assert len(uploads) == 2
    assert uploads[0][1] == "bucket-test"
    assert uploads[1][1] == "bucket-test"


def test_capture_debug_page_to_s3_logs_warning_on_failure(
    dl, monkeypatch: pytest.MonkeyPatch
):
    """Verify _capture_debug_page_to_s3 logs a warning instead of raising on failure."""
    module, _download_dir = dl

    warnings: list[str] = []
    ctx = SimpleNamespace(
        log=SimpleNamespace(info=_noop, warning=_warn_collector(warnings))
    )

    monkeypatch.setattr(module.boto3, "client", _boom_client, raising=False)

    driver = SimpleNamespace(
        page_source="<html/>", save_screenshot=_return_true
    )
    chrome_driver = SimpleNamespace(
        aws_access_key="x", aws_secret="y", aws_bucket="z"
    )

    module._capture_debug_page_to_s3(
        driver, ctx, chrome_driver, label="fail_case"
    )  # pylint: disable=protected-access
    assert warnings


def test_adaptive_report_request_requires_all_fields(dl):
    """AdaptiveReportRequest requires report_name, level_value, version_1, version_2."""
    module, _download_dir = dl
    req = module.AdaptiveReportRequest(
        report_name="R",
        level_value="L",
        version_1="V1",
        version_2="V2",
    )
    assert req.report_name == "R"
    assert req.level_value == "L"
    assert req.version_1 == "V1"
    assert req.version_2 == "V2"
