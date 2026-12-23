"""Tests for `sharepoint_export.assets._common`."""

import pathlib
from unittest import mock

import openpyxl
import pytest

from sharkninja.sharepoint_export.assets import _common
from tests.unit.sharepoint_export.assets import _common as test_common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        (
            {"name_templates": ("col",)},
            "`expression_templates` must be provided",
        ),
        (
            {
                "name_templates": ("col",),
                "expression_templates": ("expr",),
            },
            "`alias_templates` must be provided",
        ),
        (
            {
                "name_templates": ("col_1", "col_2"),
                "expression_templates": ("expr",),
                "alias_templates": ("alias_1", "alias_2"),
            },
            "`name_templates` and `expression_templates` must have the same length",
        ),
        (
            {
                "name_templates": ("col_1", "col_2"),
                "expression_templates": ("expr_1", "expr_2"),
                "alias_templates": ("alias_1",),
            },
            "`alias_templates` must have at least as many elements as `name_templates`",
        ),
    ],
)
def test_tab_spec_validates_related_templates(
    kwargs: dict[str, tuple[str, ...]],
    message: str,
) -> None:
    """Related tab templates are validated together."""
    with pytest.raises(ValueError, match=message):
        _common.TabSpec("My Sheet", "my_query.sql", **kwargs)


def test_tab_spec_stores_fields() -> None:
    """TabSpec retains its constructor values."""
    tab = _common.TabSpec("My Sheet", "my_query.sql")
    assert tab.sheet_name == "My Sheet"
    assert tab.sql_file == "my_query.sql"


def test_load_query_substitutes_params(tmp_path: pathlib.Path) -> None:
    """SQL template placeholders are replaced with supplied parameter values."""
    sql_dir = tmp_path / "sql"
    sql_dir.mkdir()
    (sql_dir / "q.sql").write_text("select '{Db}' as db, '{Year}' as yr")
    tab = _common.TabSpec("T", "q.sql")
    result = _common.load_query(tab, sql_dir, {"Db": "PROD", "Year": "2025"})
    assert result == "select 'PROD' as db, '2025' as yr"


def test_make_column_name_row_wraps_header_cells() -> None:
    """Header cells are created with wrapped text enabled."""
    worksheet = openpyxl.Workbook(write_only=True).create_sheet()
    row = _common._make_column_name_row(worksheet, ["Alpha", "Beta"])
    assert [cell.value for cell in row] == ["Alpha", "Beta"]
    assert all(cell.alignment.wrap_text for cell in row)


def test_workbook_builder_writes_rows_and_table(
    tmp_path: pathlib.Path,
) -> None:
    """Streamed worksheets include top rows, headers, data, and a table."""
    snowflake = test_common.build_snowflake_resource(
        description=[("Alpha",), ("Beta",)],
        batches=[[(1, "x"), (2, "y")]],
    )
    logger = mock.Mock()
    builder = _common.WorkbookBuilder(
        logger,
        snowflake,
        (["Label", "Value"], ["note", "kept"]),
    )

    builder.write_query_sheets("Report", "select data")

    file_path = tmp_path / "streamed.xlsx"
    builder.workbook.save(file_path)
    worksheet = openpyxl.load_workbook(file_path)["Report"]
    assert worksheet["A1"].value == "Label"
    assert worksheet["B1"].value == "Value"
    assert worksheet["A2"].value == "note"
    assert worksheet["B2"].value == "kept"
    assert worksheet["A3"].value is None
    assert worksheet["A4"].value == "Alpha"
    assert worksheet["B4"].value == "Beta"
    assert worksheet["A5"].value == 1
    assert worksheet["B5"].value == "x"
    assert worksheet["A6"].value == 2
    assert worksheet["B6"].value == "y"
    assert "Report" in worksheet.tables
    table = worksheet.tables["Report"]
    assert table.ref == "A4:B6"
    assert table.tableStyleInfo.name == "TableStyleMedium2"
    assert table.autoFilter is not None
    assert table.autoFilter.ref == table.ref
    cursor = (
        snowflake.get_connection.return_value.__enter__.return_value.cursor.return_value
    )
    cursor.execute.assert_called_once_with("select data")
    cursor.fetchmany.assert_has_calls(
        [mock.call(_common._SNOWFLAKE_BATCH_SIZE)] * 2
    )


def test_workbook_builder_starts_new_sheet_when_limit_is_hit(
    tmp_path: pathlib.Path,
) -> None:
    """Large result sets roll over to a new worksheet."""
    snowflake = test_common.build_snowflake_resource(
        description=[("Alpha",)],
        batches=[[(1,), (2,)], [(3,)]],
    )
    builder = _common.WorkbookBuilder(
        mock.Mock(), snowflake, (["Header", "1"],)
    )

    with (
        mock.patch.object(_common, "_SNOWFLAKE_BATCH_SIZE", 2),
        mock.patch.object(_common, "_EXCEL_WORKSHEET_ROW_LIMIT", 6),
    ):
        builder.write_query_sheets("Report", "select data")

    file_path = tmp_path / "split.xlsx"
    builder.workbook.save(file_path)
    workbook = openpyxl.load_workbook(file_path)
    assert workbook.sheetnames == ["Report", "Report 2"]


def test_workbook_builder_avoids_empty_trailing_sheet(
    tmp_path: pathlib.Path,
) -> None:
    """Split workbooks do not create an empty continuation worksheet."""
    snowflake = test_common.build_snowflake_resource(
        description=[("Alpha",)],
        batches=[[(1,), (2,)]],
    )
    builder = _common.WorkbookBuilder(
        mock.Mock(), snowflake, (["Header", "1"],)
    )

    with (
        mock.patch.object(_common, "_SNOWFLAKE_BATCH_SIZE", 2),
        mock.patch.object(_common, "_EXCEL_WORKSHEET_ROW_LIMIT", 6),
    ):
        builder.write_query_sheets("Report", "select data")

    file_path = tmp_path / "split.xlsx"
    builder.workbook.save(file_path)
    workbook = openpyxl.load_workbook(file_path)
    assert workbook.sheetnames == ["Report"]


def test_upload_to_sharepoint_calls_folder_upload_and_execute() -> None:
    """File uploads use the configured SharePoint folder and chunk size."""
    context = mock.Mock()
    resource = mock.Mock()
    folder = resource.get_folder.return_value
    execution = folder.resumable_upload.return_value
    file_path = pathlib.Path("report.xlsx")

    _common.upload_to_sharepoint(
        context, resource, file_path, "MySite", "Sales/Reports"
    )

    resource.get_folder.assert_called_once_with("MySite", "Sales/Reports")
    folder.resumable_upload.assert_called_once_with(
        file_path, chunk_size=_common._SHARE_POINT_BATCH_SIZE
    )
    execution.execute_query.assert_called_once_with()
