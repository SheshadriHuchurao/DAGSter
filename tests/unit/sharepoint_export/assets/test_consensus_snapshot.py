"""Tests for `sharepoint_export.assets.consensus_snapshot`."""

import datetime
import pathlib
from unittest import mock

import openpyxl
import pytest

import dagster
from sharkninja.sharepoint_export import _constants
from sharkninja.sharepoint_export.assets import _common, consensus_snapshot
from tests.unit.sharepoint_export.assets import _common as test_common

# pylint: disable=protected-access
# It is fine for tests to access protected members.


def test_detect_consensus_period_returns_year_month() -> None:
    """Detected period values are returned as integers."""
    snowflake = test_common.build_snowflake_resource((2025, 9))
    assert consensus_snapshot._detect_consensus_period(snowflake) == (2025, 9)


def test_detect_consensus_period_raises_when_missing() -> None:
    """Missing period row raises an error."""
    snowflake = test_common.build_snowflake_resource(None)
    with pytest.raises(
        RuntimeError, match="Could not detect consensus period"
    ):
        consensus_snapshot._detect_consensus_period(snowflake)


def test_load_sql() -> None:
    """Load SQL delegates to the shared loader with consensus parameters."""
    tab = _common.TabSpec("Example", "example.sql")
    with mock.patch.object(
        _common, "load_query", return_value="select 1"
    ) as load:
        sql = consensus_snapshot._load_sql(tab, 2026, 8)
    load.assert_called_once_with(
        tab,
        _constants.SQL_DIR,
        {
            "Database": _constants.DATABASE_NAME,
            "ConsensusYear": "2026",
            "ConsensusMonth": "8",
        },
    )
    assert sql == "select 1"


def test_save_workbook_creates_output_file(
    tmp_path: pathlib.Path,
) -> None:
    """Workbook is saved to the configured temporary directory."""
    workbook = openpyxl.Workbook()
    with mock.patch.object(_constants, "TMP_DIR", tmp_path):
        file_path = consensus_snapshot._save_workbook(workbook, 2026, 8)
    assert file_path.exists()
    assert file_path.parent == tmp_path
    assert "Forecast Monthly Consensus Snap_2026_08_" in file_path.name


def test_consensus_snapshot_export_uses_configured_period() -> None:
    """Configured period bypasses detection and builds each tab."""
    context = dagster.build_op_context(
        op_config={"consensus_year": 2026, "consensus_month": 9}
    )
    sharepoint_resource = mock.Mock()
    snowflake = mock.Mock()
    output_path = pathlib.Path("file.xlsx")
    builder = mock.Mock()
    builder.workbook = object()
    with (
        mock.patch.object(
            consensus_snapshot, "_detect_consensus_period"
        ) as detect,
        mock.patch.object(
            _common, "WorkbookBuilder", return_value=builder
        ) as builder_cls,
        mock.patch.object(
            consensus_snapshot,
            "_load_sql",
            side_effect=lambda tab, year, month: (
                f"{tab.sheet_name}:{year}:{month}"
            ),
        ) as load_sql,
        mock.patch.object(
            consensus_snapshot, "_save_workbook", return_value=output_path
        ) as save_workbook,
        mock.patch.object(
            consensus_snapshot, "_upload_to_sharepoint"
        ) as upload_to_sharepoint,
    ):
        consensus_snapshot.consensus_snapshot_export(
            context,
            sharepoint_resource,
            snowflake,
        )
    detect.assert_not_called()
    builder_cls.assert_called_once_with(
        context.log,
        snowflake,
        (["Consensus Year", 2026], ["Consensus Month", 9]),
    )
    assert load_sql.call_count == len(consensus_snapshot._TABS)
    assert builder.write_query_sheets.call_count == len(
        consensus_snapshot._TABS
    )
    save_workbook.assert_called_once_with(builder.workbook, 2026, 9)
    upload_to_sharepoint.assert_called_once_with(
        context,
        sharepoint_resource,
        output_path,
    )


def test_consensus_snapshot_export_detects_period_when_missing_config() -> (
    None
):
    """Missing config values trigger automatic period detection."""
    context = dagster.build_op_context(op_config={})
    sharepoint_resource = mock.Mock()
    snowflake = mock.Mock()
    output_path = pathlib.Path("file.xlsx")
    builder = mock.Mock()
    builder.workbook = object()
    with (
        mock.patch.object(
            consensus_snapshot,
            "_detect_consensus_period",
            return_value=(2026, 10),
        ) as detect,
        mock.patch.object(_common, "WorkbookBuilder", return_value=builder),
        mock.patch.object(
            consensus_snapshot, "_load_sql", return_value="select 1"
        ),
        mock.patch.object(
            consensus_snapshot, "_save_workbook", return_value=output_path
        ),
        mock.patch.object(consensus_snapshot, "_upload_to_sharepoint"),
    ):
        consensus_snapshot.consensus_snapshot_export(
            context,
            sharepoint_resource,
            snowflake,
        )
    detect.assert_called_once_with(snowflake)


def test_save_workbook_uses_utc_timestamp_format(
    tmp_path: pathlib.Path,
) -> None:
    """Filename timestamp uses UTC time formatting."""
    workbook = openpyxl.Workbook()
    fake_now = datetime.datetime(2026, 8, 27, 20, 30, 40, tzinfo=datetime.UTC)
    with (
        mock.patch.object(_constants, "TMP_DIR", tmp_path),
        mock.patch(
            "sharkninja.sharepoint_export.assets.consensus_snapshot.datetime.datetime"
        ) as mock_datetime,
    ):
        mock_datetime.now.return_value = fake_now
        file_path = consensus_snapshot._save_workbook(workbook, 2026, 8)
    mock_datetime.now.assert_has_calls(
        [
            mock.call(tz=datetime.timezone.utc),
            mock.call(tz=datetime.timezone.utc),
        ]
    )
    assert file_path.name.endswith("_20260827_203040.xlsx")


def test_upload_to_sharepoint_delegates_to_common() -> None:
    """Upload calls the common utility with the consensus folder."""
    context = mock.Mock()
    resource = mock.Mock()
    file_path = pathlib.Path("out.xlsx")
    with mock.patch.object(_common, "upload_to_sharepoint") as upload:
        consensus_snapshot._upload_to_sharepoint(context, resource, file_path)
    upload.assert_called_once_with(
        context,
        resource,
        file_path,
        _constants.SITE_NAME,
        _constants.CONSENSUS_FOLDER,
    )
