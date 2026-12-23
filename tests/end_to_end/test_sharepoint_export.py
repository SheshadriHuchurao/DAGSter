"""In this module are end-to-end tests for the package `sharepoint_export`."""

import dataclasses
import datetime
import io
import pathlib
import shutil
import types
from collections.abc import Callable, Mapping
from typing import Any, Final, cast

import office365.entity_collection
import openpyxl
import pytest

from sharkninja import definitions
from sharkninja.common import share_point, timestamp_utils
from sharkninja.sharepoint_export import _constants
from sharkninja.sharepoint_export.assets import live

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@dataclasses.dataclass(frozen=True)
class _SheetExpectations:
    """Expectations of a SharePoint file sheet."""

    max_column: int
    max_row_bounds: tuple[int, int]


_CONSENSUS_SHEET_EXPECTATIONS: Final = types.MappingProxyType(
    {
        "GMRU Export": _SheetExpectations(
            max_column=20, max_row_bounds=(600_000, 800_000)
        ),
        "NA Ship Export": _SheetExpectations(
            max_column=23, max_row_bounds=(60_000, 80_000)
        ),
        "POS Export": _SheetExpectations(
            max_column=20, max_row_bounds=(300_000, 500_000)
        ),
        "OH Export": _SheetExpectations(
            max_column=16, max_row_bounds=(600_000, 800_000)
        ),
        "SC Export": _SheetExpectations(
            max_column=21, max_row_bounds=(30_000, 50_000)
        ),
        "Events Export": _SheetExpectations(
            max_column=38, max_row_bounds=(200_000, 400_000)
        ),
    }
)
_LIVE_SHEET_EXPECTATIONS: Final = types.MappingProxyType(
    {
        "GMRU Export": _SheetExpectations(
            max_column=15, max_row_bounds=(800_000, 900_000)
        ),
        "NA Ship Export": _SheetExpectations(
            max_column=20, max_row_bounds=(600_000, 700_000)
        ),
        "POS Export": _SheetExpectations(
            max_column=15, max_row_bounds=(550_000, 650_000)
        ),
        "OH Export": _SheetExpectations(
            max_column=13, max_row_bounds=(650_000, 750_000)
        ),
        "SC Export": _SheetExpectations(
            max_column=21, max_row_bounds=(45_000, 55_000)
        ),
        "Events Export": _SheetExpectations(
            max_column=36, max_row_bounds=(550_000, 650_000)
        ),
        "POS 2025 Weekly Export": _SheetExpectations(
            max_column=14, max_row_bounds=(400_000, 500_000)
        ),
        "POS 2026 Weekly Export": _SheetExpectations(
            max_column=14, max_row_bounds=(700_000, 800_000)
        ),
        "POS 2027 Weekly Export": _SheetExpectations(
            max_column=14, max_row_bounds=(1_000_000, 1_000_010)
        ),
        "POS 2027 Weekly Export 2": _SheetExpectations(
            max_column=14, max_row_bounds=(40_000, 100_000)
        ),
    }
)


@pytest.fixture(autouse=True)
def _remove_tmp_dir() -> None:
    """Removes the temporary directory each test."""
    shutil.rmtree(_constants.TMP_DIR, ignore_errors=True)


def test_consensus_job() -> None:
    """Tests the consensus job."""
    # Overriding the folder constant to avoid polluting the real folder with test data
    _constants.CONSENSUS_FOLDER = f"tests/{_constants.CONSENSUS_FOLDER}"  # type: ignore
    workbook = _run_job_and_fetch_workbook(
        "consensus_snapshot", _fetch_consensus_workbook
    )
    _examine_consensus_file(workbook)


def test_live_job() -> None:
    """Tests the live job."""
    # Overriding the folder constant to avoid polluting the real folder with test data
    _constants.SALES_FOLDER = f"tests/{_constants.SALES_FOLDER}"  # type: ignore
    workbook = _run_job_and_fetch_workbook("live", _fetch_live_workbook)
    _examine_live_file(workbook)


def _run_job_and_fetch_workbook(
    job_name_end: str,
    fetch: Callable[[datetime.datetime, datetime.datetime], openpyxl.Workbook],
) -> openpyxl.Workbook:
    """Runs a sharepoint_export job and fetches the resulting workbook."""
    before = timestamp_utils.get_current_time_utc()
    job = definitions.defs.get_job_def(f"sharepoint_export_{job_name_end}")
    result = job.execute_in_process()
    assert result.success
    after = timestamp_utils.get_current_time_utc()
    return fetch(before, after)


def _fetch_workbook(
    folder_contents: office365.entity_collection.EntityCollection,
    file_name: str,
) -> tuple[openpyxl.Workbook, int]:
    """Downloads a named file from the given folder contents, deletes it, and returns the workbook.

    Returns a tuple of the loaded workbook and the number of bytes downloaded,
    so callers can assert on file size.
    """
    file_handle = share_point.get_item(folder_contents, file_name)
    file_contents = io.BytesIO()
    try:
        file_handle.download(file_contents).execute_query()
    finally:
        file_handle.delete_object().execute_query()
    file_size = file_contents.tell()
    file_contents.seek(0)
    return (
        openpyxl.load_workbook(file_contents, read_only=True, data_only=True),
        file_size,
    )


def _fetch_consensus_workbook(
    before: datetime.datetime,
    after: datetime.datetime,
) -> openpyxl.Workbook:
    """The consensus snapshot workbook downloaded from SharePoint."""
    resource = _get_share_point_resource()
    share_point_folder = resource.get_folder(
        _constants.SITE_NAME,
        _constants.CONSENSUS_FOLDER,
    )
    folder_contents = share_point_folder.get_files().execute_query()
    timestamp_file_name_mapping = {
        _extract_timestamp(item.name): item.name for item in folder_contents
    }
    latest_timestamp = max(timestamp_file_name_mapping.keys())
    assert before <= latest_timestamp <= after
    latest_file_name = timestamp_file_name_mapping[latest_timestamp]
    assert latest_file_name.startswith("Forecast Monthly Consensus Snap_20")
    assert latest_file_name.endswith(".xlsx")
    workbook, file_size = _fetch_workbook(folder_contents, latest_file_name)
    assert 150_000_000 < file_size < 300_000_000
    return workbook


def _fetch_live_workbook(
    before: datetime.datetime,
    after: datetime.datetime,
) -> openpyxl.Workbook:
    """The live forecast workbook downloaded from SharePoint."""
    resource = _get_share_point_resource()
    share_point_folder = resource.get_folder(
        _constants.SITE_NAME,
        _constants.SALES_FOLDER,
    )
    folder_contents = share_point_folder.get_files().execute_query()
    assert len(folder_contents) == 1
    item = folder_contents[0]
    assert item.name == live._EXCEL_FILE_NAME
    assert (
        before - datetime.timedelta(seconds=20)
        <= item.last_modified_datetime.replace(tzinfo=datetime.timezone.utc)
        <= after + datetime.timedelta(seconds=20)
    )
    workbook, file_size = _fetch_workbook(folder_contents, item.name)
    assert 3.5e8 < file_size < 4.5e8
    return workbook


def _examine_consensus_file(workbook: openpyxl.Workbook) -> None:
    """Validation checks for each sheet in the consensus workbook against defined expectations."""
    now = timestamp_utils.get_current_time_utc()
    for sheet_name, expectations in _CONSENSUS_SHEET_EXPECTATIONS.items():
        print(f"Examining sheet: {sheet_name}")
        sheet = workbook[sheet_name]
        _check_maximums(sheet, expectations)
        consensus_year = sheet["B1"].value
        assert now.year - 1 <= consensus_year <= now.year + 1
        consensus_month = sheet["B2"].value
        assert 1 <= consensus_month <= 12


def _examine_live_file(workbook: openpyxl.Workbook) -> None:
    """Validation checks for each sheet in the live workbook against defined expectations."""
    for sheet_name, expectations in _LIVE_SHEET_EXPECTATIONS.items():
        print(f"Examining sheet: {sheet_name}")
        sheet = workbook[sheet_name]
        _check_maximums(sheet, expectations)
        year_from = int(sheet["B1"].value)
        assert year_from == int(live._YEAR_FROM)
        year_to = int(sheet["B2"].value)
        assert year_to == int(live._YEAR_TO)


def _check_maximums(
    sheet: openpyxl.worksheet.worksheet.Worksheet,
    expectations: _SheetExpectations,
) -> None:
    """Checks the maximums of a sheet against the expectations."""
    sheet.calculate_dimension(force=True)
    assert sheet.max_column == expectations.max_column
    assert (
        expectations.max_row_bounds[0]
        < sheet.max_row
        < expectations.max_row_bounds[1]
    )


def _get_share_point_resource() -> share_point.Resource:
    """Initializes and returns the SharePoint resource."""
    assert definitions.defs.resources is not None
    resources = cast(Mapping[str, Any], definitions.defs.resources)
    # pylint: disable-next=unsubscriptable-object
    uninitialized = resources["sharepoint_export_resource"]
    assert isinstance(uninitialized, share_point.Resource)
    resource = uninitialized.process_config_and_initialize()
    assert isinstance(resource, share_point.Resource)
    return resource


def _extract_timestamp(file_name: str) -> datetime.datetime:
    """Extracts the timestamp from the SharePoint file name."""
    path = pathlib.Path(file_name)
    pieces = path.stem.split("_")
    date_str = pieces[-2]
    time_str = pieces[-1]
    timestamp_str = f"{date_str}_{time_str}"
    return datetime.datetime.strptime(timestamp_str, "%Y%m%d_%H%M%S").replace(
        tzinfo=datetime.timezone.utc
    )
