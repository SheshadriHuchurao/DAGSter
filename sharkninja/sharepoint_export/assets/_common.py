"""Code shared across the Dagster assets."""

import dataclasses
import pathlib
from typing import Final, Sequence

import dagster_snowflake
import openpyxl
import openpyxl.cell
import openpyxl.styles
import openpyxl.utils
import openpyxl.worksheet.filters
import openpyxl.worksheet.table
from openpyxl.worksheet import _write_only as xl_write_only

import dagster
from sharkninja.common import share_point, utils

# Microsoft Graph requires each chunk to be under 60 MiB
# and a multiple of 320 KiB
# <https://learn.microsoft.com/en-us/graph/api/driveitem-createuploadsession?view=graph-rest-1.0>.
_KIB: Final = 1024
_FACTOR_SIZE: Final = 320 * _KIB
# 56.25 MiB
_SHARE_POINT_BATCH_SIZE: Final = _FACTOR_SIZE * 180
_SNOWFLAKE_BATCH_SIZE: Final = 100_000
# https://support.microsoft.com/en-us/excel/excel-specifications-and-limits
_EXCEL_WORKSHEET_ROW_LIMIT: Final = 1_048_576


@dataclasses.dataclass(frozen=True)
class TabSpec:
    """Specification for one worksheet tab in the export workbook."""

    sheet_name: str
    sql_file: str
    name_templates: tuple[str, ...] | None = None
    expression_templates: tuple[str, ...] | None = None
    alias_templates: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        if self.name_templates is not None:
            if self.expression_templates is None:
                raise ValueError(
                    "`expression_templates` must be provided "
                    "if `name_templates` is provided"
                )
            if self.alias_templates is None:
                raise ValueError(
                    "`alias_templates` must be provided "
                    "if `name_templates` is provided"
                )
            if len(self.name_templates) != len(self.expression_templates):
                raise ValueError(
                    "`name_templates` and `expression_templates` "
                    "must have the same length"
                )
            if len(self.name_templates) > len(self.alias_templates):
                raise ValueError(
                    "`alias_templates` must have at least as many elements "
                    "as `name_templates`"
                )


def load_query(
    tab: TabSpec,
    sql_dir: pathlib.Path,
    params: dict[str, str],
) -> str:
    """Loads a query for a tab with parameters substituted."""
    sql_path = sql_dir / tab.sql_file
    sql_text = sql_path.read_text()
    return sql_text.format(**params)


class WorkbookBuilder:
    """Builds a workbook."""

    def __init__(
        self,
        logger: dagster.DagsterLogManager,
        snowflake_resource: dagster_snowflake.SnowflakeResource,
        top_rows: tuple[Sequence[str | int], ...],
    ) -> None:
        self._logger = logger
        self._snowflake_resource = snowflake_resource
        self._top_rows = top_rows
        # A write-only workbook flushes rows to the XLSX archive as they are
        # appended instead of retaining a Cell object for every value in memory.
        self._workbook = openpyxl.Workbook(write_only=True)

    @property
    def workbook(self) -> openpyxl.Workbook:
        """Returns the constructed workbook."""
        return self._workbook

    def write_query_sheets(
        self,
        first_sheet_name: str,
        query: str,
    ) -> None:
        """Streams query results into named worksheets."""
        self._logger.info(
            f'Building sheets whose names start with "{first_sheet_name}"'
        )
        sheet_count = 1
        sheet_name = first_sheet_name
        with self._snowflake_resource.get_connection() as connection:
            cursor = connection.cursor()
            utils.log_sql(self._logger, sheet_name, query)
            cursor.execute(query)
            column_names = [
                description[0] for description in cursor.description
            ]
            worksheet = self._initialize_worksheet(sheet_name, column_names)
            header_row_count = len(self._top_rows) + 2
            row_count = header_row_count
            should_start_new_sheet = False
            while rows := cursor.fetchmany(_SNOWFLAKE_BATCH_SIZE):
                if should_start_new_sheet:
                    self._logger.info(
                        "Starting a new worksheet because the current one is full"
                    )
                    sheet_count += 1
                    sheet_name = f"{first_sheet_name} {sheet_count}"
                    worksheet = self._initialize_worksheet(
                        sheet_name, column_names
                    )
                    row_count = header_row_count
                    should_start_new_sheet = False
                for row in rows:
                    worksheet.append(row)
                row_count += len(rows)
                if (
                    row_count
                    > _EXCEL_WORKSHEET_ROW_LIMIT - _SNOWFLAKE_BATCH_SIZE
                ):
                    _add_table(
                        worksheet,
                        sheet_name,
                        column_names,
                        header_row_count,
                        row_count,
                    )
                    self._logger.info(
                        f'Worksheet "{sheet_name}" has {row_count} rows'
                    )
                    should_start_new_sheet = True
        if not should_start_new_sheet:
            _add_table(
                worksheet,
                sheet_name,
                column_names,
                header_row_count,
                row_count,
            )
            self._logger.info(f'Worksheet "{sheet_name}" has {row_count} rows')

    def _initialize_worksheet(
        self,
        sheet_name: str,
        column_names: Sequence[str],
    ) -> xl_write_only.WriteOnlyWorksheet:
        worksheet = self._workbook.create_sheet(title=sheet_name)
        _configure_columns(worksheet, column_names)
        for header_row in (*self._top_rows, []):
            worksheet.append(header_row)
        column_name_row = _make_column_name_row(worksheet, column_names)
        worksheet.append(column_name_row)
        return worksheet


def _configure_columns(
    worksheet: xl_write_only.WriteOnlyWorksheet, column_names: Sequence[str]
) -> None:
    """Configures worksheet widths before rows are flushed to disk."""
    for column_index, column_name in enumerate(column_names, start=1):
        worksheet.column_dimensions[
            openpyxl.utils.get_column_letter(column_index)
        ].width = max(len(str(column_name)) + 2, 10)


def _make_column_name_row(
    worksheet: xl_write_only.WriteOnlyWorksheet, column_names: Sequence[str]
) -> list[openpyxl.cell.cell.Cell]:
    """Creates wrapped write-only cells for a table header row."""
    cells = []
    for column_name in column_names:
        cell = openpyxl.cell.WriteOnlyCell(worksheet, value=column_name)
        cell.alignment = openpyxl.styles.Alignment(wrap_text=True)
        cells.append(cell)
    return cells


def _add_table(
    worksheet: xl_write_only.WriteOnlyWorksheet,
    sheet_name: str,
    column_names: Sequence[str],
    header_row_number: int,
    row_count: int,
) -> None:
    """Adds Excel table metadata to a streamed worksheet."""
    last_column = openpyxl.utils.get_column_letter(len(column_names))
    table = openpyxl.worksheet.table.Table(
        displayName=sheet_name.replace(" ", "_"),
        ref=f"A{header_row_number}:{last_column}{row_count}",
        tableColumns=[
            openpyxl.worksheet.table.TableColumn(
                id=index, name=str(column_name)
            )
            for index, column_name in enumerate(column_names, start=1)
        ],
    )
    table.autoFilter = openpyxl.worksheet.filters.AutoFilter(ref=table.ref)
    table.tableStyleInfo = openpyxl.worksheet.table.TableStyleInfo(
        name="TableStyleMedium2",
        showFirstColumn=False,
        showLastColumn=False,
        showRowStripes=True,
        showColumnStripes=False,
    )
    worksheet.add_table(table)


def upload_to_sharepoint(
    context: dagster.AssetExecutionContext,
    resource: share_point.Resource,
    file_path: pathlib.Path,
    site_name: str,
    folder_path: str,
) -> None:
    """A file uploaded to the configured SharePoint site folder."""
    folder = resource.get_folder(site_name, folder_path)
    context.log.info(
        f'Uploading "{file_path.name}" to SharePoint folder "{folder_path}"'
    )
    folder.resumable_upload(
        file_path, chunk_size=_SHARE_POINT_BATCH_SIZE
    ).execute_query()
    context.log.info("Upload complete")
