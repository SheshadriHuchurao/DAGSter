"""CAT Source DAGster assets to migrate data from SharePoint to S3 to Snowflake.

This module handles the extraction of CAT source data from the 'Action Log' sheet
in SharePoint Excel files. It processes each file within specified categories,
cleans the data, and uploads it to S3.

Uses clean_dataframe() from util.py for:
- Removing "Unnamed" columns
- Cleaning column names (lowercase, replace spaces)
- Renaming duplicate columns
- Adding file_name metadata
- Adding created_timestamp metadata

Metadata Columns Added (at END):
- file_name: Name of the SharePoint file being loaded
- created_timestamp: Timestamp when data was pulled (YYYY-MM-DD HH:MM:SS)

Dagster Assets:
1. cat_sharepoint_to_s3: Extract CAT data from SharePoint and upload to S3.
2. cat_s3_to_snowflake: Load CAT data from S3 into Snowflake.
"""

import datetime
import io
from pathlib import PurePosixPath
from typing import Any

import pandas as pd
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource
from dotenv import load_dotenv
from openpyxl import load_workbook
from snowflake.connector.errors import DatabaseError

from dagster import AssetExecutionContext, asset
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
    CAT_COST_TRACKER_SUB_FOLDER,
    CAT_REPORT_FILE_PREFIX,
    CAT_REPORT_S3_BASE_PATH,
    CAT_REPORT_SHAREPOINT_SITE_NAME,
    CAT_REPORT_STAGE_NAME,
    CAT_ROOT_FOLDER,
    PARSE_HEADER_FILE_FORMAT,
    SKIP_HEADER_FILE_FORMAT,
)
from sharkninja.apac_supply_chain.resources.utils import (
    FileFormatParams,
    StageParams,
    TableParams,
    clean_dataframe,
    create_file_formats,
    create_stage_in_snowflake,
    create_table_from_all_file,
    download_sharepoint_file,
    generate_s3_path,
    get_cat_sharepoint_helper,
    get_logger,
    get_sharepoint_files,
    log_current_db_info,
    sanitize_name,
    set_database_and_schema,
)
from sharkninja.common.constants import BUCKET
from sharkninja.common.division import FileDef
from sharkninja.common.utils import upload_to_s3


def get_current_date_folder_cat() -> str:
    """Return current date in YYYY-MM-DD format."""
    return datetime.date.today().strftime("%Y-%m-%d")


class CatFileDef(FileDef):
    """Temporary subclass to safely instantiate FileDef for CAT."""

    def __init__(self, path: PurePosixPath):
        """Initialize CatFileDef with path and extension."""
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "extension", "csv")

    def s3_path_apac(self):
        """Public Method for CAT Source File Def Class"""
        print("This is S3 Path for cat source")


# ============================================================================
# Helper Functions - SharePoint to S3
# ============================================================================


def _validate_file_prefix_cat(
    file_cat: Any, context_cat: AssetExecutionContext
) -> bool:
    """Validate if the file has the correct prefix."""
    if not file_cat.name.startswith(CAT_REPORT_FILE_PREFIX):
        context_cat.log.debug(
            f"CAT Report | Skipping file {file_cat.name} (prefix mismatch)"
        )
        return False
    return True


def _validate_action_log_sheet_exists_cat(
    xls_cat: pd.ExcelFile,
    file_name_cat: str,
    context_cat: AssetExecutionContext,
) -> bool:
    """Validate if 'Action Log' sheet exists in the Excel file."""
    if "Action Log" not in xls_cat.sheet_names:
        context_cat.log.warning(
            f"CAT Report | Skipping {file_name_cat}: 'Action Log' sheet not found"
        )
        return False
    return True


def _read_action_log_sheet_cat(
    xls_cat: pd.ExcelFile,
) -> pd.DataFrame:
    """Read the 'Action Log' sheet from the Excel file."""
    try:
        return pd.read_excel(
            xls_cat, sheet_name="Action Log", engine="openpyxl"
        )
    except (IndexError, KeyError) as e:
        # If style parsing fails, try with read_only mode
        # Re-open the file path from the ExcelFile object
        raise RuntimeError(
            f"Failed to read 'Action Log' sheet due to style error: {e}. "
            "ExcelFile already loaded - cannot retry with read_only mode."
        ) from e


def _convert_to_csv_bytes_cat(df_cat: pd.DataFrame) -> io.BytesIO:
    """Convert DataFrame to CSV bytes."""
    return io.BytesIO(df_cat.to_csv(index=False).encode())


def _upload_cat_file_to_s3_cat(
    s3_resource_cat: s3.S3Resource,
    s3_path_cat: str,
    csv_bytes_cat: io.BytesIO,
    file_name_cat: str,
    context_cat: AssetExecutionContext,
) -> bool:
    """Upload CSV file to S3."""
    try:
        file_def_cat = CatFileDef(PurePosixPath(s3_path_cat))
        upload_to_s3(
            s3_resource_cat,
            file_def_cat,
            file_like_object=csv_bytes_cat,
        )
        context_cat.log.info(
            f"CAT Report | ✓ Uploaded {file_name_cat} to S3 path: "
            f"S3://{BUCKET}/{s3_path_cat}"
        )
        return True
    except RuntimeError as e_cat:
        context_cat.log.error(
            f"CAT Report | Error uploading {file_name_cat} to S3: {e_cat}",
            exc_info=True,
        )
        return False


def _process_single_cat_file_cat(  # pylint: disable=too-many-locals,too-many-return-statements,too-many-statements
    file_cat: Any,
    category_name_cat: str,
    s3_resource_cat: s3.S3Resource,
    current_date_folder_cat: str,
    context_cat: AssetExecutionContext,
) -> bool:
    """Process a single CAT Excel file and upload to S3."""
    try:
        if not _validate_file_prefix_cat(file_cat, context_cat):
            return False

        context_cat.log.info(f"CAT Report | Downloading file: {file_cat.name}")
        file_stream_cat = download_sharepoint_file(file_cat)

        # Try reading with openpyxl, with fallback for corrupted styles
        try:
            xls_cat = pd.ExcelFile(file_stream_cat, engine="openpyxl")
        except (IndexError, KeyError) as style_error:
            context_cat.log.warning(
                f"CAT Report | Style parsing error for {file_cat.name}, "
                f"retrying with read_only mode: {style_error}"
            )
            # Reset the stream and retry with read_only mode to bypass style parsing
            file_stream_cat.seek(0)
            try:
                # Use openpyxl directly with read_only mode to bypass style issues
                wb_cat = load_workbook(
                    file_stream_cat,
                    read_only=True,
                    data_only=True,
                    keep_links=False,
                    rich_text=False,
                )

                # Check if Action Log sheet exists
                if "Action Log" not in wb_cat.sheetnames:
                    context_cat.log.warning(
                        f"CAT Report | Skipping {file_cat.name}: 'Action Log' sheet not found"
                    )
                    wb_cat.close()
                    return False

                # Read the sheet data
                ws_cat = wb_cat["Action Log"]
                data_cat = list(ws_cat.values)
                wb_cat.close()

                # Convert to DataFrame
                if data_cat:
                    full_df_cat = pd.DataFrame(
                        data_cat[1:], columns=data_cat[0]
                    )
                else:
                    context_cat.log.warning(
                        f"CAT Report | Skipping {file_cat.name}: 'Action Log' sheet is empty"
                    )
                    return False

                # Skip the ExcelFile validation and jump directly to processing
                cleaned_df_cat = clean_dataframe(full_df_cat, file_cat.name)

                s3_path_cat = generate_s3_path(
                    CAT_REPORT_S3_BASE_PATH,
                    category_name_cat,
                    file_cat.name,
                    current_date_folder_cat,
                )

                csv_bytes_cat = _convert_to_csv_bytes_cat(cleaned_df_cat)

                return _upload_cat_file_to_s3_cat(
                    s3_resource_cat,
                    s3_path_cat,
                    csv_bytes_cat,
                    file_cat.name,
                    context_cat,
                )
            except (
                IndexError,
                OSError,
                ValueError,
                KeyError,
            ) as fallback_error:
                context_cat.log.error(
                    f"CAT Report | Failed to read {file_cat.name} even with "
                    f"read_only mode (corrupted file - skipping): {fallback_error}"
                )
                return False

        if not _validate_action_log_sheet_exists_cat(
            xls_cat, file_cat.name, context_cat
        ):
            return False

        try:
            full_df_cat = _read_action_log_sheet_cat(xls_cat)
        except (IndexError, KeyError, RuntimeError) as read_error:
            context_cat.log.warning(
                f"CAT Report | Failed to read 'Action Log' sheet from {file_cat.name}, "
                f"retrying with read_only mode: {read_error}"
            )
            # Reset and retry with read_only mode using openpyxl directly
            file_stream_cat.seek(0)
            try:
                wb_cat = load_workbook(
                    file_stream_cat,
                    read_only=True,
                    data_only=True,
                    keep_links=False,
                    rich_text=False,
                )
                ws_cat = wb_cat["Action Log"]
                data_cat = list(ws_cat.values)
                wb_cat.close()

                if data_cat:
                    full_df_cat = pd.DataFrame(
                        data_cat[1:], columns=data_cat[0]
                    )
                else:
                    context_cat.log.warning(
                        f"CAT Report | 'Action Log' sheet is empty in {file_cat.name}"
                    )
                    return False
            except (IndexError, OSError, ValueError, KeyError) as final_error:
                context_cat.log.error(
                    f"CAT Report | Failed to read {file_cat.name} even with "
                    f"read_only mode (corrupted file - skipping): {final_error}"
                )
                return False

        cleaned_df_cat = clean_dataframe(full_df_cat, file_cat.name)

        s3_path_cat = generate_s3_path(
            CAT_REPORT_S3_BASE_PATH,
            category_name_cat,
            file_cat.name,
            current_date_folder_cat,
        )

        csv_bytes_cat = _convert_to_csv_bytes_cat(cleaned_df_cat)

        return _upload_cat_file_to_s3_cat(
            s3_resource_cat,
            s3_path_cat,
            csv_bytes_cat,
            file_cat.name,
            context_cat,
        )

    except (FileNotFoundError, RuntimeError) as e_cat:
        context_cat.log.error(
            f"CAT Report | Error processing file {file_cat.name}: {e_cat}",
            exc_info=True,
        )
        return False


def _process_category_files_cat(
    category_cat: Any,
    s3_resource_cat: s3.S3Resource,
    current_date_folder_cat: str,
    context_cat: AssetExecutionContext,
) -> tuple[int, int]:
    """Process all files in a SharePoint category."""
    files_processed_cat = 0
    files_skipped_cat = 0
    try:
        context_cat.log.info(
            f"CAT Report | Processing category: {category_cat.name}"
        )
        files_cat = get_sharepoint_files(category_cat)

        if not files_cat:
            context_cat.log.warning(
                f"CAT Report | No files found in category: {category_cat.name}"
            )
            return 0, 0

        for file_cat in files_cat:
            if _process_single_cat_file_cat(
                file_cat,
                category_cat.name,
                s3_resource_cat,
                current_date_folder_cat,
                context_cat,
            ):
                files_processed_cat += 1
            else:
                files_skipped_cat += 1

    except RuntimeError as e_cat:
        context_cat.log.error(
            f"CAT Report | Error processing category {category_cat.name}: {e_cat}",
            exc_info=True,
        )
    return files_processed_cat, files_skipped_cat


@asset
def cat_sharepoint_to_s3(
    context: AssetExecutionContext, s3_resource: s3.S3Resource
) -> None:
    """Extract CAT Source data from SharePoint and upload to S3."""
    load_dotenv()
    current_date_folder_cat = get_current_date_folder_cat()
    context.log.info("=" * 80)
    context.log.info("CAT Report | STARTING CAT EXTRACTION")
    context.log.info("=" * 80)

    helper_cat = get_cat_sharepoint_helper(
        context,
        site_name=CAT_REPORT_SHAREPOINT_SITE_NAME,
        root_folder_name=CAT_ROOT_FOLDER,
        sub_folder=CAT_COST_TRACKER_SUB_FOLDER,
    )

    total_files_processed = 0
    total_files_skipped = 0

    for category_cat in helper_cat.category_folders:
        # Exclude the folder named 'Commodity - New'
        if category_cat.name.strip().lower() == "commodity - new":
            context.log.info(
                f"CAT Report | Skipping excluded folder: {category_cat.name}"
            )
            continue
        processed, skipped = _process_category_files_cat(
            category_cat, s3_resource, current_date_folder_cat, context
        )
        total_files_processed += processed
        total_files_skipped += skipped

    context.log.info("=" * 80)
    context.log.info("CAT Report | CAT EXTRACTION SUMMARY")
    context.log.info(
        f"CAT Report | Total files processed: {total_files_processed}"
    )
    context.log.info(
        f"CAT Report | Total files skipped: {total_files_skipped}"
    )
    context.log.info("=" * 80)


# ============================================================================
# Helper Functions - S3 to Snowflake
# ============================================================================


def _setup_snowflake_stage_and_formats_cat(
    stage_params_cat: StageParams,
    file_format_params_cat: FileFormatParams,
    context_cat: AssetExecutionContext,
) -> bool:
    """Create Snowflake stage and file formats for CAT."""
    try:
        context_cat.log.info("CAT Report | Creating Snowflake stage...")
        create_stage_in_snowflake(stage_params_cat)
        context_cat.log.info("CAT Report | Creating file formats...")
        create_file_formats(file_format_params_cat)
        context_cat.log.info(
            "CAT Report | ✓ Snowflake stage and file formats created successfully"
        )
        return True
    except (DatabaseError, RuntimeError) as e_cat:
        context_cat.log.error(
            f"CAT Report | Error creating stage/formats: {e_cat}",
            exc_info=True,
        )
        return False


def _load_category_to_snowflake_cat(
    category_name_cat: str,
    current_date_folder_cat: str,
    connection_cat: Any,
    s3_resource_cat: s3.S3Resource,
    context_cat: AssetExecutionContext,
) -> None:
    """Load data for a single category from S3 to Snowflake."""
    try:
        sanitized_category_name = sanitize_name(category_name_cat)
        full_s3_path = (
            f"{CAT_REPORT_S3_BASE_PATH}/"
            f"{sanitized_category_name}/"
            f"{current_date_folder_cat}"
        )
        table_params = TableParams(
            context=context_cat,
            connection=connection_cat,
            category_name=sanitized_category_name,
            stage_name=CAT_REPORT_STAGE_NAME,
            parse_format=PARSE_HEADER_FILE_FORMAT,
            skip_format=SKIP_HEADER_FILE_FORMAT,
            full_s3_path=full_s3_path,
            date_folder=current_date_folder_cat,
            report_name="COMMODITY_NEW",
        )

        context_cat.log.info(
            f"CAT Report | Creating tables for category: {category_name_cat}"
        )
        context_cat.log.info(f"CAT Report | from S3 path: {full_s3_path}")
        create_table_from_all_file(table_params, s3_resource_cat)
        context_cat.log.info(
            f"CAT Report | ✓ Tables created successfully for category: {category_name_cat}"
        )

    except FileNotFoundError as e_cat:
        context_cat.log.error(
            f"CAT Report | Error Processing Category Folder: {category_name_cat}: {e_cat}",
            exc_info=True,
        )


@asset(deps=["cat_sharepoint_to_s3"])
def cat_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """Load CAT Commodity-New report data from S3 into Snowflake."""
    load_dotenv()
    current_date_folder_cat = get_current_date_folder_cat()
    logger_cat = get_logger()

    context.log.info("=" * 80)
    context.log.info("CAT Report | STARTING CAT S3 TO SNOWFLAKE LOAD")
    context.log.info("=" * 80)

    helper_cat = get_cat_sharepoint_helper(
        context,
        site_name=CAT_REPORT_SHAREPOINT_SITE_NAME,
        root_folder_name=CAT_ROOT_FOLDER,
        sub_folder=CAT_COST_TRACKER_SUB_FOLDER,
    )

    with snowflake.get_connection() as connection_cat:
        set_database_and_schema(
            connection_cat,
            logger_cat,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )
        log_current_db_info(connection_cat, context)
        context.log.info("CAT Report | Starting S3 → Snowflake load process")

        try:
            stage_params_cat = StageParams(
                logger=logger_cat,
                s3_resource=s3_resource,
                connection=connection_cat,
                stage_name=CAT_REPORT_STAGE_NAME,
                s3_path=CAT_REPORT_S3_BASE_PATH,
            )
            file_format_params_cat = FileFormatParams(
                context=context,
                connection=connection_cat,
                parse_format=PARSE_HEADER_FILE_FORMAT,
                skip_format=SKIP_HEADER_FILE_FORMAT,
            )

            if not _setup_snowflake_stage_and_formats_cat(
                stage_params_cat, file_format_params_cat, context
            ):
                return

            for category_cat in helper_cat.category_folders:
                # Exclude the folder named 'Commodity - New' from S3-to-Snowflake load
                if category_cat.name.strip().lower() == "commodity - new":
                    context.log.info(
                        f"CAT Report | Skipping excluded folder: {category_cat.name}"
                    )
                    continue
                _load_category_to_snowflake_cat(
                    category_cat.name,
                    current_date_folder_cat,
                    connection_cat,
                    s3_resource,
                    context,
                )

            context.log.info("=" * 80)
            context.log.info(
                "CAT Report | CAT S3 to Snowflake load completed successfully"
            )
            context.log.info("=" * 80)

        except (DatabaseError, RuntimeError) as e_cat:
            context.log.error(
                f"CAT Report | Error during S3 → Snowflake setup process: {e_cat}",
                exc_info=True,
            )
            raise
