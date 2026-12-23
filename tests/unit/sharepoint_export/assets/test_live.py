"""Tests for `sharepoint_export.assets.live`."""

import pathlib
from unittest import mock

import openpyxl
import pytest

import dagster
from sharkninja.sharepoint_export import _constants
from sharkninja.sharepoint_export.assets import _common, live

# pylint: disable=protected-access
# It is fine for tests to access protected members.


def test_load_query_substitutes_database_and_years() -> None:
    """Load query passes database and year parameters to the shared loader."""
    tab = _common.TabSpec("GMRU Export", "live_gmru_export.sql")
    with mock.patch.object(
        _common, "load_query", return_value="select 1"
    ) as load:
        result = live._load_query(tab)
    load.assert_called_once_with(
        tab,
        _constants.SQL_DIR,
        {
            "Database": _constants.DATABASE_NAME,
            "YearFrom": live._YEAR_FROM,
            "YearTo": live._YEAR_TO,
        },
    )
    assert result == "select 1"


def test_build_additional_params_returns_empty_for_simple_tab() -> None:
    """Tabs without templates do not add extra SQL parameters."""
    assert not live._build_additional_params(
        _common.TabSpec("GMRU Export", "live_gmru_export.sql")
    )


def test_build_additional_params_expands_yearly_templates() -> None:
    """Tabs with templates produce CTE, filter, and final-column values."""
    tab = _common.TabSpec(
        "NA Ship Export",
        "live_na_ship_export.sql",
        name_templates=("ship_{FiscalYear}",),
        expression_templates=("SUM({FiscalYear})",),
        alias_templates=('ship_{FiscalYear} AS "{FiscalYear} Ship"',),
    )

    params = live._build_additional_params(tab)

    assert params["CteColumns"] == (
        "SUM(2025) AS ship_2025,\n"
        "SUM(2026) AS ship_2026,\n"
        "SUM(2027) AS ship_2027"
    )
    assert (
        params["Condition"]
        == "ship_2025 <> 0 OR\nship_2026 <> 0 OR\nship_2027 <> 0"
    )
    assert params["FinalColumns"] == (
        'ship_2025 AS "2025 Ship",\n'
        'ship_2026 AS "2026 Ship",\n'
        'ship_2027 AS "2027 Ship"'
    )


def test_build_additional_params_requires_expression_templates() -> None:
    """Name templates without expressions raise an error."""
    tab = _common.TabSpec("Broken", "broken.sql")
    object.__setattr__(tab, "name_templates", ("ship_{FiscalYear}",))

    with pytest.raises(ValueError, match="but no expression templates"):
        live._build_additional_params(tab)


def test_build_additional_params_requires_alias_templates() -> None:
    """Name templates without aliases raise an error."""
    tab = _common.TabSpec("Broken", "broken.sql")
    object.__setattr__(tab, "name_templates", ("ship_{FiscalYear}",))
    object.__setattr__(tab, "expression_templates", ("SUM({FiscalYear})",))

    with pytest.raises(ValueError, match="but no alias templates"):
        live._build_additional_params(tab)


def test_load_query_merges_additional_params() -> None:
    """Additional params are merged into the shared loader call."""
    tab = _common.TabSpec("GMRU Export", "live_gmru_export.sql")
    additional_params = {"Condition": "ship_2025 <> 0"}

    with mock.patch.object(
        _common, "load_query", return_value="select 1"
    ) as load:
        result = live._load_query(tab, additional_params)

    load.assert_called_once_with(
        tab,
        _constants.SQL_DIR,
        {
            "Database": _constants.DATABASE_NAME,
            "YearFrom": live._YEAR_FROM,
            "YearTo": live._YEAR_TO,
            "Condition": "ship_2025 <> 0",
        },
    )
    assert result == "select 1"


def test_save_workbook_creates_file(tmp_path: pathlib.Path) -> None:
    """Workbook is saved to the configured temporary directory."""
    workbook = openpyxl.Workbook()
    with mock.patch.object(_constants, "TMP_DIR", tmp_path):
        file_path = live._save_workbook(workbook)
    assert file_path.exists()
    assert file_path.parent == tmp_path
    assert file_path.name == live._EXCEL_FILE_NAME


def test_upload_to_sharepoint_delegates_to_common() -> None:
    """Upload calls the common utility with the module-level site and folder."""
    context = mock.Mock()
    resource = mock.Mock()
    file_path = pathlib.Path("out.xlsx")
    with mock.patch.object(_common, "upload_to_sharepoint") as upload:
        live._upload_to_sharepoint(context, resource, file_path)
    upload.assert_called_once_with(
        context,
        resource,
        file_path,
        _constants.SITE_NAME,
        _constants.SALES_FOLDER,
    )


def test_live_forecast_export_builds_and_uploads_workbook() -> None:
    """Asset materializes every tab and uploads the resulting workbook."""
    context = dagster.build_op_context()
    sharepoint_resource = mock.Mock()
    snowflake = mock.Mock()
    output_path = pathlib.Path("Forecast Monthly.xlsx")
    builder = mock.Mock()
    builder.workbook = object()
    with (
        mock.patch.object(
            _common, "WorkbookBuilder", return_value=builder
        ) as builder_cls,
        mock.patch.object(
            live,
            "_load_query",
            side_effect=lambda tab, params=None: tab.sheet_name,
        ) as load_query,
        mock.patch.object(
            live, "_save_workbook", return_value=output_path
        ) as save_workbook,
        mock.patch.object(live, "_upload_to_sharepoint") as upload,
    ):
        live.live_forecast_export(context, sharepoint_resource, snowflake)

    builder_cls.assert_called_once_with(context.log, snowflake, live._TOP_ROWS)
    assert load_query.call_count == len(live._FIXED_TABS) + len(live._YEARS)
    assert builder.write_query_sheets.call_count == len(
        live._FIXED_TABS
    ) + len(live._YEARS)
    fixed_sheet_names = [tab.sheet_name for tab in live._FIXED_TABS]
    assert [
        call.args[0]
        for call in builder.write_query_sheets.call_args_list[
            : len(live._FIXED_TABS)
        ]
    ] == fixed_sheet_names
    assert [
        call.args[0] for call in builder.write_query_sheets.call_args_list[-3:]
    ] == [f"POS {year} Weekly Export" for year in live._YEARS]
    save_workbook.assert_called_once_with(builder.workbook)
    upload.assert_called_once_with(context, sharepoint_resource, output_path)
