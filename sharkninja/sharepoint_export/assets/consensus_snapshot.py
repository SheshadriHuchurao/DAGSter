"""This module exports a multi-tab Excel workbook to SharePoint."""

import datetime
import pathlib
from typing import Final

import dagster_snowflake
import openpyxl

import dagster
from sharkninja.common import share_point
from sharkninja.sharepoint_export import _constants
from sharkninja.sharepoint_export.assets import _common

_TABS: Final = (
    _common.TabSpec("GMRU Export", "consensus_gmru_export_sql.sql"),
    _common.TabSpec(
        "NA Ship Export",
        "consensus_na_ship_export_sql.sql",
    ),
    _common.TabSpec("POS Export", "consensus_pos_export_sql.sql"),
    _common.TabSpec("OH Export", "consensus_oh_export_sql.sql"),
    _common.TabSpec("SC Export", "consensus_sc_export_sql.sql"),
    _common.TabSpec(
        "Events Export",
        "consensus_event_export_sql.sql",
    ),
)


@dagster.asset(
    compute_kind="sharepoint",
    config_schema={
        "consensus_year": dagster.Field(
            int,
            is_required=False,
            description="Override consensus year (auto-detected if omitted).",
        ),
        "consensus_month": dagster.Field(
            int,
            is_required=False,
            description="Override consensus month (auto-detected if omitted).",
        ),
    },
)
def consensus_snapshot_export(
    context: dagster.AssetExecutionContext,
    sharepoint_export_resource: share_point.Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Forecast Monthly Consensus Snap workbook uploaded to SharePoint.

    A multi-tab Excel workbook containing GMRU, NA Ship, POS, OH, SC, and
    Events export data from Snowflake, written to the ConsensusSnapshot
    folder on the GlobalDataExports SharePoint site.
    """
    cfg = context.op_execution_context.op_config
    if cfg.get("consensus_year") and cfg.get("consensus_month"):
        consensus_year = cfg["consensus_year"]
        consensus_month = cfg["consensus_month"]
    else:
        consensus_year, consensus_month = _detect_consensus_period(snowflake)
    context.log.info(
        f"Consensus period: {consensus_year}-{consensus_month:02d}"
    )
    builder = _common.WorkbookBuilder(
        context.log,
        snowflake,
        (
            ["Consensus Year", consensus_year],
            ["Consensus Month", consensus_month],
        ),
    )
    for tab in _TABS:
        context.log.info(f"Building tab: {tab.sheet_name}")
        query = _load_sql(tab, consensus_year, consensus_month)
        builder.write_query_sheets(tab.sheet_name, query)
    file_path = _save_workbook(
        builder.workbook, consensus_year, consensus_month
    )
    context.log.info(f"Workbook saved: {file_path}")
    _upload_to_sharepoint(context, sharepoint_export_resource, file_path)


def _detect_consensus_period(
    snowflake: dagster_snowflake.SnowflakeResource,
) -> tuple[int, int]:
    """The current consensus year and month from Snowflake."""
    sql_path = _constants.SQL_DIR / "detect_consensus_period.sql"
    sql = sql_path.read_text().format(Database=_constants.DATABASE_NAME)
    with snowflake.get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(sql)
        row = cursor.fetchone()
    if not row:
        raise RuntimeError("Could not detect consensus period")
    return int(row[0]), int(row[1])


def _load_sql(
    tab: _common.TabSpec,
    consensus_year: int,
    consensus_month: int,
) -> str:
    """The SQL text for a tab with parameters substituted."""
    params: dict[str, str] = {
        "Database": _constants.DATABASE_NAME,
        "ConsensusYear": str(consensus_year),
        "ConsensusMonth": str(consensus_month),
    }
    return _common.load_query(tab, _constants.SQL_DIR, params)


def _save_workbook(
    workbook: openpyxl.Workbook,
    consensus_year: int,
    consensus_month: int,
) -> pathlib.Path:
    """The path to the saved workbook file."""
    _constants.TMP_DIR.mkdir(exist_ok=True)
    now = datetime.datetime.now(tz=datetime.timezone.utc)
    timestamp = now.strftime("%Y%m%d_%H%M%S")
    file_name = (
        f"Forecast Monthly Consensus Snap"
        f"_{consensus_year}_{consensus_month:02d}"
        f"_{timestamp}.xlsx"
    )
    file_path = _constants.TMP_DIR / file_name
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
        _constants.CONSENSUS_FOLDER,
    )
