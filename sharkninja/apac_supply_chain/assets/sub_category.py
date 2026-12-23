"""Sub Category DAGster assets to migrate data from SharePoint to S3.

This module handles extraction of sub category data from SharePoint.
Searches for files directly under SUB_CAT_SHAREPOINT_ROOT_SUB_FOLDER
(not in category folders).
Filters files by SUB_CAT_FILE_NAME_PREFIX.
Brings all columns without filtering + adds metadata columns
(file_name, created_timestamp).

Dagster Assets:
1. sub_cat_sharepoint_to_s3: Extract sub category from SharePoint to S3
2. sub_cat_s3_to_snowflake: Load sub category from S3 to Snowflake
"""

import datetime
import io
from pathlib import PurePosixPath
from typing import Any, List, Tuple

import pandas as pd
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource
from dotenv import load_dotenv
from snowflake.connector.errors import DatabaseError

from dagster import AssetExecutionContext, asset
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
    PARSE_HEADER_FILE_FORMAT,
    SKIP_HEADER_FILE_FORMAT,
    SUB_CAT_FILE_NAME_PREFIX,
    SUB_CAT_S3_BASE_PATH,
    SUB_CAT_SHAREPOINT_ROOT_FOLDER,
    SUB_CAT_SHAREPOINT_ROOT_SUB_FOLDER,
    SUB_CAT_SHAREPOINT_SITE_NAME,
    SUB_CAT_SHEET_NAME,
    SUB_CAT_STAGE_NAME,
    SUB_CAT_TABLE_NAME,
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
    get_logger,
    get_sharepoint_resource,
    get_sharepoint_site,
    log_current_db_info,
    set_database_and_schema,
)
from sharkninja.common.constants import BUCKET
from sharkninja.common.division import FileDef
from sharkninja.common.utils import upload_to_s3


def get_current_date_folder_sub_cat() -> str:
    """Return current date in YYYY-MM-DD format."""
    return datetime.date.today().strftime("%Y-%m-%d")


class SubCategoryFileDef(FileDef):
    """Temporary subclass to safely instantiate FileDef."""

    def __init__(self, path: PurePosixPath):
        """Initialize SubCategoryFileDef with path and extension."""
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "extension", "csv")

    def s3_path_sub_category(self):
        """This public funtion for Sub Category File Def Class"""
        print("This is S3 Path for Sub Category")


# ============================================================================
# Helper Functions - SharePoint Access (Direct Files)
# ============================================================================


def _get_sharepoint_sub_folder_sub_cat(
    context_sub_cat: AssetExecutionContext,
) -> Any:
    """Access SharePoint sub-folder directly (no category folders).

    Navigates to: {site_name}/{root_folder}/{sub_folder}

    Args:
        context_sub_cat: Dagster asset execution context

    Returns:
        Any: SharePoint folder object

    Raises:
        ValueError: If folder not found
    """
    try:
        context_sub_cat.log.info(
            "Sub Category Report | Connecting to SharePoint..."
        )
        context_sub_cat.log.info(
            f"Sub Category Report | Site: {SUB_CAT_SHAREPOINT_SITE_NAME}"
        )
        context_sub_cat.log.info(
            f"Sub Category Report | Root Folder: "
            f"{SUB_CAT_SHAREPOINT_ROOT_FOLDER}"
        )
        context_sub_cat.log.info(
            f"Sub Category Report | Sub Folder: "
            f"{SUB_CAT_SHAREPOINT_ROOT_SUB_FOLDER}"
        )

        sharepoint_sub_cat = get_sharepoint_resource(context_sub_cat)
        site_sub_cat = get_sharepoint_site(
            context_sub_cat, sharepoint_sub_cat, SUB_CAT_SHAREPOINT_SITE_NAME
        )

        documents_sub_cat = site_sub_cat.lists["Documents"]

        context_sub_cat.log.info(
            f"Sub Category Report | Accessing root folder: "
            f"{SUB_CAT_SHAREPOINT_ROOT_FOLDER}"
        )
        root_folders_sub_cat = (
            documents_sub_cat.drive.root.get_folders().execute_query()
        )
        root_folder_sub_cat = next(
            (
                f_sub_cat
                for f_sub_cat in root_folders_sub_cat
                if f_sub_cat.name == SUB_CAT_SHAREPOINT_ROOT_FOLDER
            ),
            None,
        )

        if not root_folder_sub_cat:
            raise ValueError(
                f"Root folder '{SUB_CAT_SHAREPOINT_ROOT_FOLDER}' not found."
            )

        context_sub_cat.log.info(
            "Sub Category Report | ✓ Root folder accessed successfully"
        )

        context_sub_cat.log.info(
            f"Sub Category Report | Accessing sub folder: "
            f"{SUB_CAT_SHAREPOINT_ROOT_SUB_FOLDER}"
        )
        sub_folder_sub_cat = (
            root_folder_sub_cat.get_by_path(SUB_CAT_SHAREPOINT_ROOT_SUB_FOLDER)
            .get()
            .execute_query()
        )

        context_sub_cat.log.info(
            "Sub Category Report | ✓ Sub folder accessed successfully"
        )
        return sub_folder_sub_cat

    except ValueError as e_sub_cat:
        context_sub_cat.log.error(
            f"Sub Category Report | ValueError accessing SharePoint: "
            f"{e_sub_cat}",
            exc_info=True,
        )
        raise
    except RuntimeError as e_sub_cat:
        context_sub_cat.log.error(
            f"Sub Category Report | Error accessing SharePoint folder: "
            f"{e_sub_cat}",
            exc_info=True,
        )
        raise


def _get_files_from_sub_folder_sub_cat(
    context_sub_cat: AssetExecutionContext, sub_folder_sub_cat: Any
) -> List[Any]:
    """Get all files from SharePoint sub-folder.

    Args:
        context_sub_cat: Dagster asset execution context
        sub_folder_sub_cat: SharePoint sub-folder object

    Returns:
        List[Any]: List of file objects

    Raises:
        RuntimeError: If files cannot be retrieved
    """
    try:
        context_sub_cat.log.info(
            "Sub Category Report | Retrieving files from sub-folder..."
        )
        files_sub_cat = sub_folder_sub_cat.get_files().execute_query()

        context_sub_cat.log.info(
            f"Sub Category Report | Found {len(files_sub_cat)} files "
            "in sub-folder"
        )
        file_names_sub_cat = [
            file_sub_cat.name for file_sub_cat in files_sub_cat
        ]
        context_sub_cat.log.info(
            f"Sub Category Report | Files: {file_names_sub_cat}"
        )

        return files_sub_cat

    except RuntimeError as e_sub_cat:
        context_sub_cat.log.error(
            f"Sub Category Report | RuntimeError retrieving files: "
            f"{e_sub_cat}",
            exc_info=True,
        )
        raise


# ============================================================================
# Helper Functions - File Filtering
# ============================================================================


def _filter_files_by_prefix_sub_cat(
    files_sub_cat: List[Any],
    context_sub_cat: AssetExecutionContext,
) -> Tuple[List[Any], int]:
    """Filter files by SUB_CAT_FILE_NAME_PREFIX.

    Args:
        files_sub_cat: List of SharePoint file objects
        context_sub_cat: Dagster asset execution context

    Returns:
        Tuple[List[Any], int]: Tuple of (filtered_files, skipped_count)
    """
    filtered_files_sub_cat = []
    skipped_count_sub_cat = 0

    for file_sub_cat in files_sub_cat:
        if file_sub_cat.name.startswith(SUB_CAT_FILE_NAME_PREFIX):
            filtered_files_sub_cat.append(file_sub_cat)
            context_sub_cat.log.debug(
                f"Sub Category Report | Including file: {file_sub_cat.name} "
                f"(matches prefix: {SUB_CAT_FILE_NAME_PREFIX})"
            )
        else:
            skipped_count_sub_cat += 1
            context_sub_cat.log.debug(
                f"Sub Category Report | Skipping file: {file_sub_cat.name} "
                f"(does not match prefix: {SUB_CAT_FILE_NAME_PREFIX})"
            )

    context_sub_cat.log.info(
        f"Sub Category Report | File filtering: "
        f"{len(filtered_files_sub_cat)} files match prefix "
        f"'{SUB_CAT_FILE_NAME_PREFIX}', {skipped_count_sub_cat} files skipped"
    )

    return filtered_files_sub_cat, skipped_count_sub_cat


# ============================================================================
# Helper Functions - SharePoint to S3
# ============================================================================


def _validate_file_extension_sub_cat(
    file_sub_cat: Any, context_sub_cat: AssetExecutionContext
) -> bool:
    """Validate if file is an Excel file.

    Args:
        file_sub_cat: SharePoint file object
        context_sub_cat: Dagster asset execution context

    Returns:
        bool: True if file is Excel format, False otherwise
    """
    if not file_sub_cat.name.lower().endswith((".xlsx", ".xls", ".xlsm")):
        context_sub_cat.log.debug(
            f"Sub Category Report | Skipping file {file_sub_cat.name} "
            "(not an Excel file)"
        )
        return False
    return True


def _download_and_parse_excel_sub_cat(
    file_sub_cat: Any, context_sub_cat: AssetExecutionContext
) -> Tuple[bool, pd.DataFrame, int]:
    """Download file from SharePoint and parse Excel sheet.

    Brings all columns without filtering.
    Does NOT add metadata columns here (added by clean_dataframe).

    Args:
        file_sub_cat: SharePoint file object
        context_sub_cat: Dagster asset execution context

    Returns:
        Tuple[bool, pd.DataFrame, int]: Tuple of (success, dataframe,
        row_count)
    """
    try:
        context_sub_cat.log.info(
            f"Sub Category Report | Downloading file: {file_sub_cat.name}"
        )
        file_stream_sub_cat = download_sharepoint_file(file_sub_cat)

        xls_sub_cat = pd.ExcelFile(file_stream_sub_cat, engine="openpyxl")

        if SUB_CAT_SHEET_NAME not in xls_sub_cat.sheet_names:
            context_sub_cat.log.warning(
                f"Sub Category Report | Skipping {file_sub_cat.name}: "
                f"'{SUB_CAT_SHEET_NAME}' sheet not found. "
                f"Available sheets: {xls_sub_cat.sheet_names}"
            )
            return False, None, 0

        df_sub_cat = pd.read_excel(
            xls_sub_cat,
            sheet_name=SUB_CAT_SHEET_NAME,
            engine="openpyxl",
        )

        row_count_sub_cat = len(df_sub_cat)
        context_sub_cat.log.info(
            f"Sub Category Report | ✓ Downloaded & parsed "
            f"{file_sub_cat.name}: {row_count_sub_cat} rows"
        )
        return True, df_sub_cat, row_count_sub_cat

    except FileNotFoundError as e_sub_cat:
        context_sub_cat.log.error(
            f"Sub Category Report | FileNotFoundError downloading/"
            f"parsing file {file_sub_cat.name}: {e_sub_cat}",
            exc_info=True,
        )
        return False, None, 0
    except RuntimeError as e_sub_cat:
        context_sub_cat.log.error(
            f"Sub Category Report | Error downloading/parsing file "
            f"{file_sub_cat.name}: {e_sub_cat}",
            exc_info=True,
        )
        return False, None, 0


def _reorder_columns_with_metadata_last_sub_cat(
    df_sub_cat: pd.DataFrame, context_sub_cat: AssetExecutionContext
) -> pd.DataFrame:
    """Reorder DataFrame columns to put metadata columns at the end.

    Metadata columns: file_name, created_timestamp

    Args:
        df_sub_cat: Input DataFrame with metadata columns
        context_sub_cat: Dagster asset execution context

    Returns:
        pd.DataFrame: DataFrame with metadata columns moved to end

    Raises:
        RuntimeError: If reordering operation fails
    """
    try:
        all_columns_sub_cat = df_sub_cat.columns.tolist()

        metadata_cols_sub_cat = ["file_name", "created_timestamp"]

        original_cols_sub_cat = [
            col_sub
            for col_sub in all_columns_sub_cat
            if col_sub not in metadata_cols_sub_cat
        ]
        present_metadata_cols_sub_cat = [
            col_sub
            for col_sub in metadata_cols_sub_cat
            if col_sub in all_columns_sub_cat
        ]

        reordered_columns_sub_cat = (
            original_cols_sub_cat + present_metadata_cols_sub_cat
        )

        df_sub_cat = df_sub_cat[reordered_columns_sub_cat]

        context_sub_cat.log.info(
            "Sub Category Report | ✓ Reordered columns: metadata "
            "columns moved to end"
        )

        return df_sub_cat

    except RuntimeError as e_sub_cat:
        context_sub_cat.log.error(
            f"Sub Category Report | Error reordering columns: {e_sub_cat}",
            exc_info=True,
        )
        raise


def _convert_to_csv_bytes_sub_cat(df_sub_cat: pd.DataFrame) -> io.BytesIO:
    """Convert DataFrame to CSV bytes.

    Args:
        df_sub_cat: DataFrame to convert (includes metadata at end)

    Returns:
        io.BytesIO: BytesIO object containing CSV data
    """
    csv_bytes_sub_cat = io.BytesIO(df_sub_cat.to_csv(index=False).encode())
    return csv_bytes_sub_cat


def _upload_file_to_s3_sub_cat(
    s3_resource_sub_cat: s3.S3Resource,
    s3_path_sub_cat: str,
    csv_bytes_sub_cat: io.BytesIO,
    file_name_sub_cat: str,
    context_sub_cat: AssetExecutionContext,
) -> bool:
    """Upload CSV file to S3.

    Args:
        s3_resource_sub_cat: Dagster S3Resource
        s3_path_sub_cat: Target S3 path
        csv_bytes_sub_cat: CSV data as BytesIO
        file_name_sub_cat: Original file name for logging
        context_sub_cat: Dagster asset execution context

    Returns:
        bool: True if successful, False otherwise
    """
    try:
        file_def_sub_cat = SubCategoryFileDef(PurePosixPath(s3_path_sub_cat))
        upload_to_s3(
            s3_resource_sub_cat,
            file_def_sub_cat,
            file_like_object=csv_bytes_sub_cat,
        )
        context_sub_cat.log.info(
            f"Sub Category Report | ✓ Uploaded {file_name_sub_cat} "
            f"to S3 path: S3://{BUCKET}/{s3_path_sub_cat}"
        )
        return True
    except RuntimeError as e_sub_cat:
        context_sub_cat.log.error(
            f"Sub Category Report | Error uploading {file_name_sub_cat} "
            f"to S3: {e_sub_cat}",
            exc_info=True,
        )
        return False


def _process_single_file_sub_cat(
    file_sub_cat: Any,
    s3_resource_sub_cat: s3.S3Resource,
    current_date_folder_sub_cat: str,
    context_sub_cat: AssetExecutionContext,
) -> bool:
    """Process single sub category file through to S3.

    Processing steps:
    1. Validate file extension
    2. Download and parse Excel
    3. Use clean_dataframe() to clean data and add metadata
    4. Reorder columns to put metadata at end
    5. Convert to CSV
    6. Upload to S3

    Args:
        file_sub_cat: SharePoint file object
        s3_resource_sub_cat: Dagster S3Resource
        current_date_folder_sub_cat: Current date in YYYY-MM-DD format
        context_sub_cat: Dagster asset execution context

    Returns:
        bool: True if successful, False otherwise
    """
    try:
        if not _validate_file_extension_sub_cat(file_sub_cat, context_sub_cat):
            return False

        context_sub_cat.log.info(
            f"Sub Category Report | Processing file: {file_sub_cat.name}"
        )

        success_sub_cat, df_sub_cat, total_sub_cat = (
            _download_and_parse_excel_sub_cat(file_sub_cat, context_sub_cat)
        )
        if not success_sub_cat:
            return False
        context_sub_cat.log.info(f"After parsing {total_sub_cat}")

        df_sub_cat = clean_dataframe(df_sub_cat, file_sub_cat.name)

        context_sub_cat.log.info(
            "Sub Category Report | ✓ Applied clean_dataframe(): "
            "Removed Unnamed, cleaned columns, added file_name and "
            "created_timestamp"
        )

        df_sub_cat = _reorder_columns_with_metadata_last_sub_cat(
            df_sub_cat, context_sub_cat
        )

        s3_path_sub_cat = generate_s3_path(
            SUB_CAT_S3_BASE_PATH,
            SUB_CAT_TABLE_NAME,
            file_sub_cat.name,
            current_date_folder_sub_cat,
        )

        context_sub_cat.log.info(
            f"Sub Category Report | Generated S3 path: "
            f"s3://{BUCKET}/{s3_path_sub_cat}"
        )

        csv_bytes_sub_cat = _convert_to_csv_bytes_sub_cat(df_sub_cat)
        return _upload_file_to_s3_sub_cat(
            s3_resource_sub_cat,
            s3_path_sub_cat,
            csv_bytes_sub_cat,
            file_sub_cat.name,
            context_sub_cat,
        )

    except FileNotFoundError as e_sub_cat:
        context_sub_cat.log.error(
            f"Sub Category Report | FileNotFoundError processing file "
            f"{file_sub_cat.name}: {e_sub_cat}",
            exc_info=True,
        )
        return False
    except RuntimeError as e_sub_cat:
        context_sub_cat.log.error(
            f"Sub Category Report | Unexpected error processing file "
            f"{file_sub_cat.name}: {e_sub_cat}",
            exc_info=True,
        )
        return False


def _process_files_with_prefix_sub_cat(
    files_sub_cat: List[Any],
    s3_resource_sub_cat: s3.S3Resource,
    current_date_folder_sub_cat: str,
    context_sub_cat: AssetExecutionContext,
) -> Tuple[int, int]:
    """Process all filtered sub category files.

    Args:
        files_sub_cat: List of SharePoint file objects
        s3_resource_sub_cat: Dagster S3Resource
        current_date_folder_sub_cat: Current date in YYYY-MM-DD format
        context_sub_cat: Dagster asset execution context

    Returns:
        Tuple[int, int]: Tuple of (files_processed, files_skipped)
    """
    files_processed_sub_cat = 0
    files_skipped_sub_cat = 0

    for file_sub_cat in files_sub_cat:
        try:
            if _process_single_file_sub_cat(
                file_sub_cat,
                s3_resource_sub_cat,
                current_date_folder_sub_cat,
                context_sub_cat,
            ):
                files_processed_sub_cat += 1
            else:
                files_skipped_sub_cat += 1

        except FileNotFoundError as e_sub_cat:
            context_sub_cat.log.error(
                f"Sub Category Report | FileNotFoundError processing "
                f"{file_sub_cat.name}: {e_sub_cat}",
                exc_info=True,
            )
            files_skipped_sub_cat += 1

    return files_processed_sub_cat, files_skipped_sub_cat


# ============================================================================
# Main Asset: sub_cat_sharepoint_to_s3
# ============================================================================


@asset
def sub_cat_sharepoint_to_s3(
    context: AssetExecutionContext, s3_resource: s3.S3Resource
) -> None:
    """Extract sub category data from SharePoint and upload to S3.

    Searches for files DIRECTLY under SUB_CAT_SHAREPOINT_ROOT_SUB_FOLDER.
    Does NOT look in category folders.
    Brings all columns without filtering.
    Filters files by SUB_CAT_FILE_NAME_PREFIX.
    Uses clean_dataframe() from util.py to clean data and add metadata.
    Adds metadata columns (file_name, created_timestamp) at END.

    Processing Steps:
    1. Connect to SharePoint
    2. Navigate to: {root_folder}/{sub_folder}
    3. Get all FILES from this folder (not category folders)
    4. Filter files by SUB_CAT_FILE_NAME_PREFIX
    5. For each matching file:
       a. Validate it's an Excel file
       b. Download from SharePoint
       c. Read Excel sheet (ALL columns)
       d. Use clean_dataframe() to:
          - Remove "Unnamed" columns
          - Clean column names (lowercase, replace spaces)
          - Rename duplicate columns
          - Add file_name metadata
          - Add created_timestamp metadata
       e. Reorder columns (metadata at end)
       f. Upload cleaned data to S3

    Metadata Columns (at END):
    - file_name: Name of the SharePoint file
    - created_timestamp: Timestamp when data was pulled
      (YYYY-MM-DD HH:MM:SS)

    Args:
        context: Dagster asset execution context
        s3_resource: Dagster S3Resource for S3 operations

    Returns:
        None - Uploads files to S3 as side effect
    """
    load_dotenv()
    current_date_folder_sub_cat = get_current_date_folder_sub_cat()

    context.log.info("=" * 80)
    context.log.info("Sub Category Report | STARTING SUB CATEGORY EXTRACTION")
    context.log.info("=" * 80)
    context.log.info(
        f"Sub Category Report | SharePoint Site: "
        f"{SUB_CAT_SHAREPOINT_SITE_NAME}"
    )
    context.log.info(
        f"Sub Category Report | Root Folder: {SUB_CAT_SHAREPOINT_ROOT_FOLDER}"
    )
    context.log.info(
        f"Sub Category Report | Sub Folder: "
        f"{SUB_CAT_SHAREPOINT_ROOT_SUB_FOLDER}"
    )
    context.log.info(
        "Sub Category Report | Note: Searching for FILES directly "
        "(not category folders)"
    )
    context.log.info(
        f"Sub Category Report | File Prefix Filter: "
        f"{SUB_CAT_FILE_NAME_PREFIX}"
    )
    context.log.info(
        f"Sub Category Report | Excel Sheet: {SUB_CAT_SHEET_NAME}"
    )
    context.log.info(
        f"Sub Category Report | S3 Base Path: {SUB_CAT_S3_BASE_PATH}"
    )
    context.log.info(
        f"Sub Category Report | S3 Upload Path Pattern: "
        f"{SUB_CAT_S3_BASE_PATH}/{SUB_CAT_TABLE_NAME}/{{date}}/{{filename}}.csv"
    )
    context.log.info(
        "Sub Category Report | Metadata columns (at END): file_name, "
        "created_timestamp"
    )
    context.log.info(
        "Sub Category Report | Using clean_dataframe() from util.py "
        "for data cleaning"
    )

    try:
        sub_folder_sub_cat = _get_sharepoint_sub_folder_sub_cat(context)

        all_files_sub_cat = _get_files_from_sub_folder_sub_cat(
            context, sub_folder_sub_cat
        )

        (
            filtered_files_sub_cat,
            prefix_skipped_sub_cat,
        ) = _filter_files_by_prefix_sub_cat(all_files_sub_cat, context)

        (
            processed_sub_cat,
            skipped_sub_cat,
        ) = _process_files_with_prefix_sub_cat(
            filtered_files_sub_cat,
            s3_resource,
            current_date_folder_sub_cat,
            context,
        )

        context.log.info("=" * 80)
        context.log.info(
            "Sub Category Report | SUB CATEGORY SHAREPOINT TO S3 SUMMARY:"
        )
        context.log.info("=" * 80)
        context.log.info(
            f"Sub Category Report | Total files found: "
            f"{len(all_files_sub_cat)}"
        )
        context.log.info(
            f"Sub Category Report | Files with matching prefix: "
            f"{len(filtered_files_sub_cat)}"
        )
        context.log.info(
            f"Sub Category Report | Files skipped (prefix mismatch): "
            f"{prefix_skipped_sub_cat}"
        )
        context.log.info(
            f"Sub Category Report | Files successfully processed: "
            f"{processed_sub_cat}"
        )
        context.log.info(
            f"Sub Category Report | Files failed processing: "
            f"{skipped_sub_cat}"
        )
        context.log.info(
            f"Sub Category Report | Total processed: {processed_sub_cat}"
        )
        context.log.info("=" * 80)

    except (FileNotFoundError, RuntimeError, ValueError) as e_sub_cat:
        context.log.error(
            f"Sub Category Report | Error in Sub Category "
            f"SharePoint to S3: {e_sub_cat}",
            exc_info=True,
        )
        raise


# ============================================================================
# Helper Functions - S3 to Snowflake
# ============================================================================


def _setup_snowflake_stage_and_formats_sub_cat(
    stage_params_sub_cat: StageParams,
    file_format_params_sub_cat: FileFormatParams,
    context_sub_cat: AssetExecutionContext,
) -> bool:
    """Create Snowflake stage and file formats.

    Args:
        stage_params_sub_cat: Parameters for stage creation
        file_format_params_sub_cat: Parameters for file format creation
        context_sub_cat: Dagster asset execution context

    Returns:
        bool: True if successful, False otherwise
    """
    try:
        context_sub_cat.log.info(
            "Sub Category Report | Creating Snowflake stage..."
        )
        create_stage_in_snowflake(stage_params_sub_cat)

        context_sub_cat.log.info(
            "Sub Category Report | Creating file formats..."
        )
        create_file_formats(file_format_params_sub_cat)

        context_sub_cat.log.info(
            "Sub Category Report | ✓ Snowflake stage and file "
            "formats created successfully"
        )
        return True
    except (DatabaseError, RuntimeError) as e_sub_cat:
        context_sub_cat.log.error(
            f"Sub Category Report | Error creating stage/formats: "
            f"{e_sub_cat}",
            exc_info=True,
        )
        return False


def _build_table_params_sub_cat(
    current_date_folder_sub_cat: str,
    context_sub_cat: AssetExecutionContext,
    connection_sub_cat: Any,
) -> TableParams:
    """Build parameters for sub category table creation.

    Args:
        current_date_folder_sub_cat: Current date in YYYY-MM-DD format
        context_sub_cat: Dagster asset execution context
        connection_sub_cat: Snowflake connection object

    Returns:
        TableParams: TableParams object configured for sub
        category table
    """
    full_s3_path_sub_cat = (
        f"{SUB_CAT_S3_BASE_PATH}/"
        f"{SUB_CAT_TABLE_NAME}/"
        f"{current_date_folder_sub_cat}"
    )

    return TableParams(
        context=context_sub_cat,
        connection=connection_sub_cat,
        category_name=SUB_CAT_TABLE_NAME,
        stage_name=SUB_CAT_STAGE_NAME,
        parse_format=PARSE_HEADER_FILE_FORMAT,
        skip_format=SKIP_HEADER_FILE_FORMAT,
        full_s3_path=full_s3_path_sub_cat,
        date_folder=current_date_folder_sub_cat,
        report_name="SUB_CATEGORY",
    )


def _load_to_snowflake_sub_cat(
    table_params_sub_cat: TableParams,
    s3_resource_sub_cat: s3.S3Resource,
    context_sub_cat: AssetExecutionContext,
) -> bool:
    """Load sub category data from S3 to Snowflake.

    Args:
        table_params_sub_cat: Parameters for table creation
        s3_resource_sub_cat: Dagster S3Resource
        context_sub_cat: Dagster asset execution context

    Returns:
        bool: True if successful, False otherwise
    """
    try:
        context_sub_cat.log.info(
            f"Sub Category Report | Creating table from S3 path: "
            f"{table_params_sub_cat.full_s3_path}"
        )
        create_table_from_all_file(table_params_sub_cat, s3_resource_sub_cat)

        context_sub_cat.log.info(
            f"Sub Category Report | ✓ Table '{SUB_CAT_TABLE_NAME}' "
            "created successfully with metadata columns (file_name, "
            "created_timestamp at END)"
        )
        return True
    except RuntimeError as e_sub_cat:
        context_sub_cat.log.error(
            f"Sub Category Report | Error loading data to Snowflake: "
            f"{e_sub_cat}",
            exc_info=True,
        )
        return False


# ============================================================================
# Main Asset: sub_cat_s3_to_snowflake
# ============================================================================


@asset(deps=["sub_cat_sharepoint_to_s3"])
def sub_cat_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """Load sub category data from S3 into Snowflake.

    Loads CSV files with metadata columns (file_name,
    created_timestamp at END).

    Processing Steps:
    1. Connect to Snowflake using SnowflakeResource
    2. Create S3 stage for data transfer
    3. Create file formats for CSV parsing
    4. Create and load Snowflake table from S3 files
    5. Table includes metadata columns at end: file_name,
       created_timestamp

    Args:
        context: Dagster asset execution context
        s3_resource: Dagster S3Resource for S3 operations
        snowflake: Dagster SnowflakeResource for Snowflake connection

    Returns:
        None - Loads data into Snowflake as side effect
    """
    load_dotenv()
    current_date_folder_sub_cat = get_current_date_folder_sub_cat()

    logger_sub_cat = get_logger()

    context.log.info("=" * 80)
    context.log.info(
        "Sub Category Report | STARTING SUB CATEGORY S3 TO SNOWFLAKE LOAD"
    )
    context.log.info("=" * 80)

    with snowflake.get_connection() as connection_sub_cat:
        set_database_and_schema(
            connection_sub_cat,
            logger_sub_cat,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )

        context.log.info(
            f"Sub Category Report | Connected to Snowflake: "
            f"{APAC_SNOWFLAKE_DATABASE}.{APAC_SNOWFLAKE_SCHEMA}"
        )

        log_current_db_info(connection_sub_cat, context)
        context.log.info(
            "Sub Category Report | Starting Sub Category S3 → "
            "Snowflake load"
        )
        context.log.info(
            f"Sub Category Report | Loading from S3 base path: "
            f"{SUB_CAT_S3_BASE_PATH}"
        )
        context.log.info(
            f"Sub Category Report | Full S3 path for Snowflake: "
            f"{SUB_CAT_S3_BASE_PATH}/{SUB_CAT_TABLE_NAME}/{current_date_folder_sub_cat}"
        )
        context.log.info(f"Sub Category Report | Table: {SUB_CAT_TABLE_NAME}")
        context.log.info(f"Sub Category Report | Stage: {SUB_CAT_STAGE_NAME}")
        context.log.info(
            "Sub Category Report | Table includes metadata columns "
            "(file_name, created_timestamp at END)"
        )

        try:
            stage_params_sub_cat = StageParams(
                logger=logger_sub_cat,
                s3_resource=s3_resource,
                connection=connection_sub_cat,
                stage_name=SUB_CAT_STAGE_NAME,
                s3_path=SUB_CAT_S3_BASE_PATH,
            )

            file_format_params_sub_cat = FileFormatParams(
                context=context,
                connection=connection_sub_cat,
                parse_format=PARSE_HEADER_FILE_FORMAT,
                skip_format=SKIP_HEADER_FILE_FORMAT,
            )

            if not _setup_snowflake_stage_and_formats_sub_cat(
                stage_params_sub_cat, file_format_params_sub_cat, context
            ):
                context.log.error(
                    "Sub Category Report | Failed to setup Snowflake "
                    "stage and formats"
                )
                return

            table_params_sub_cat = _build_table_params_sub_cat(
                current_date_folder_sub_cat, context, connection_sub_cat
            )

            if not _load_to_snowflake_sub_cat(
                table_params_sub_cat, s3_resource, context
            ):
                context.log.error(
                    "Sub Category Report | Failed to load data to Snowflake"
                )
                return

            context.log.info(
                "Sub Category Report | ✓ Sub Category S3 to "
                "Snowflake load completed successfully"
            )
            context.log.info("=" * 80)

        except (DatabaseError, RuntimeError) as e_sub_cat:
            context.log.error(
                f"Sub Category Report | Error during Sub "
                f"Category load: {e_sub_cat}",
                exc_info=True,
            )
            raise
