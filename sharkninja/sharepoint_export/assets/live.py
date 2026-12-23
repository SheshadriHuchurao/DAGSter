"""This module delivers a "live" forecast to a SharePoint site."""

import pathlib
from typing import Final

import dagster_snowflake
import openpyxl

import dagster
from sharkninja.common import share_point
from sharkninja.sharepoint_export import _constants
from sharkninja.sharepoint_export.assets import _common

_FIXED_TABS: Final = (
    _common.TabSpec("GMRU Export", "live_gmru_export.sql"),
    _common.TabSpec(
        "NA Ship Export",
        "live_na_ship_export.sql",
        name_templates=(
            "proposed_ship_amount_{FiscalYear}",
            "proposed_ship_units_{FiscalYear}",
        ),
        expression_templates=(
            """
            ROUND(
                SUM(IFF(fiscal_year = {FiscalYear}, proposed_ship_amount, 0))
            )
            """,
            """
            ROUND(
                SUM(IFF(fiscal_year = {FiscalYear}, proposed_ship_units, 0))
            )
            """,
        ),
        alias_templates=(
            """
            proposed_ship_amount_{FiscalYear}
              AS "{FiscalYear} Proposed Shipment $"
            """,
            """
            proposed_ship_amount_{FiscalYear}
              AS "{FiscalYear} Proposed Shipment (Local Currency)"
            """,
            """
            proposed_ship_units_{FiscalYear}
              AS "{FiscalYear} Proposed Shipment Units"
            """,
        ),
    ),
    _common.TabSpec("POS Export", "live_pos_export.sql"),
    _common.TabSpec(
        "OH Export",
        "live_oh_export.sql",
        name_templates=("proposed_retail_inventory_{FiscalYear}",),
        expression_templates=(
            """
            ROUND(
                SUM(
                    IFF(
                        fiscal_year = {FiscalYear},
                        proposed_retail_inventory,
                        0
                    )
                )
            )
            """,
        ),
        alias_templates=(
            """
            proposed_retail_inventory_{FiscalYear}
              AS "{FiscalYear} Retail Inventory with Proposed"
            """,
        ),
    ),
    _common.TabSpec("SC Export", "live_sc_export.sql"),
    _common.TabSpec("Events Export", "live_event_export.sql"),
)
_YEAR_FROM: Final = "2025"
_YEAR_TO: Final = "2027"
_YEARS: Final = tuple(
    str(year) for year in range(int(_YEAR_FROM), int(_YEAR_TO) + 1)
)
_TOP_ROWS: Final = (["Year From", _YEAR_FROM], ["Year To", _YEAR_TO])
_EXCEL_FILE_NAME: Final = "Forecast Monthly.xlsx"


@dagster.asset(compute_kind="sharepoint")
def live_forecast_export(
    context: dagster.AssetExecutionContext,
    sharepoint_export_resource: share_point.Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """`Forecast Monthly.xlsx` uploaded to a SharePoint site."""
    builder = _common.WorkbookBuilder(context.log, snowflake, _TOP_ROWS)
    for tab in _FIXED_TABS:
        additional_params = _build_additional_params(tab)
        query = _load_query(tab, additional_params)
        builder.write_query_sheets(tab.sheet_name, query)
    for year in _YEARS:
        tab = _common.TabSpec(
            f"POS {year} Weekly Export", "live_pos_weekly_export.sql"
        )
        query = _load_query(tab, {"FiscalYear": year})
        builder.write_query_sheets(tab.sheet_name, query)
    file_path = _save_workbook(builder.workbook)
    context.log.info(f"Workbook saved: {file_path}")
    _upload_to_sharepoint(context, sharepoint_export_resource, file_path)


def _build_additional_params(tab: _common.TabSpec) -> dict[str, str]:
    """Builds additional parameters for a tab's query."""
    additional_params: dict[str, str] = {}
    if tab.name_templates:
        cte_columns: list[str] = []
        conditions: list[str] = []
        final_columns: list[str] = []
        if not tab.expression_templates:
            raise ValueError(
                f"Tab {tab.sheet_name} has name templates "
                "but no expression templates"
            )
        for name_template, expression_template in zip(
            tab.name_templates, tab.expression_templates
        ):
            for year in _YEARS:
                name = name_template.format(FiscalYear=year)
                expression = expression_template.format(FiscalYear=year)
                cte_columns.append(f"{expression} AS {name}")
                conditions.append(f"{name} <> 0")
        additional_params["CteColumns"] = ",\n".join(cte_columns)
        additional_params["Condition"] = " OR\n".join(conditions)
        if not tab.alias_templates:
            raise ValueError(
                f"Tab {tab.sheet_name} has name templates "
                "but no alias templates"
            )
        for alias_template in tab.alias_templates:
            for year in _YEARS:
                alias = alias_template.format(FiscalYear=year)
                final_columns.append(alias)
        additional_params["FinalColumns"] = ",\n".join(final_columns)
    return additional_params


def _load_query(
    tab: _common.TabSpec, additional_params: dict[str, str] | None = None
) -> str:
    """Loads a query for a tab with parameters substituted."""
    params: dict[str, str] = {
        "Database": _constants.DATABASE_NAME,
        "YearFrom": _YEAR_FROM,
        "YearTo": _YEAR_TO,
    }
    if additional_params:
        params.update(additional_params)
    return _common.load_query(tab, _constants.SQL_DIR, params)


def _save_workbook(workbook: openpyxl.Workbook) -> pathlib.Path:
    """Saves the workbook to a file."""
    _constants.TMP_DIR.mkdir(exist_ok=True)
    file_path = _constants.TMP_DIR / _EXCEL_FILE_NAME
    workbook.save(file_path)
    return file_path


def _upload_to_sharepoint(
    context: dagster.AssetExecutionContext,
    resource: share_point.Resource,
    file_path: pathlib.Path,
) -> None:
    """Uploads a file to the configured SharePoint folder."""
    _common.upload_to_sharepoint(
        context,
        resource,
        file_path,
        _constants.SITE_NAME,
        _constants.SALES_FOLDER,
    )
