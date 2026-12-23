"""Unit tests for the pipeline configuration module."""

import pathlib
from types import SimpleNamespace
from typing import BinaryIO
from unittest import mock

import office365.onedrive.driveitems.driveItem as drive_item
import pytest

import dagster
from sharkninja.dtc_pricing import _config, _constants


@pytest.fixture(autouse=True)
def _redirect_tmp_dir(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Redirects the module's temporary directory to a test-scoped path."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path / "tmp_dtc_pricing")


def test_from_yaml_file(capsys: pytest.CaptureFixture[str]) -> None:
    """Tests the function `from_yaml_file`."""
    config_file = _build_config_file(
        b"---\nyear: 2026\ndestinations:\n  - snowflake\n..."
    )

    context = dagster.build_sensor_context()

    config = _config.from_yaml_file(context.log, config_file)
    captured = capsys.readouterr()
    assert (
        "Config file downloaded from SharePoint and parsed. "
        "Config dict: {'year': 2026, 'destinations': ['snowflake']}"
    ) in captured.err
    assert (
        "Config object created: year=2026 "
        "destinations=[<Destination.SNOWFLAKE: 'snowflake'>]"
    ) in captured.err
    assert isinstance(config, _config.PromoConfig)
    assert config.year == 2026
    assert config.destinations == [_config.Destination.SNOWFLAKE]


@pytest.mark.parametrize(
    "contents, match",
    [
        (b"", "Config file is empty."),
        (
            b"Run the promo calendar pipeline.",
            "Config file contents:\nRun the promo calendar pipeline.",
        ),
        (
            b"---\nyear: 2026\n...",
            "Config file contents:\n---\nyear: 2026\n...",
        ),
        (b"items: [1, ", r"Config file contents:\nitems: \[1, "),
    ],
    ids=["empty", "invalid", "missing_key", "syntax"],
)
def test_from_yaml_file_error(contents: bytes, match: str) -> None:
    """Tests that `from_yaml_file` raises `ConfigError` for bad config files."""
    config_file = _build_config_file(contents)

    context = dagster.build_sensor_context()

    with pytest.raises(_config.ConfigError, match=match):
        _config.from_yaml_file(context.log, config_file)


def _build_config_file(contents: bytes) -> drive_item.DriveItem:
    """A mock SharePoint config file whose download writes `contents`."""

    def download(local_file: BinaryIO) -> SimpleNamespace:
        local_file.write(contents)
        return SimpleNamespace(execute_query=lambda: None)

    config_file = mock.create_autospec(drive_item.DriveItem, instance=True)
    config_file.download.side_effect = download
    return config_file
