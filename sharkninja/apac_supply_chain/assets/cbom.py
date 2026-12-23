"""CBOM DAGster assets to migrate data from SharePoint to S3 to Snowflake.

This module handles the extraction of CBOM detailed records from SharePoint.
It dynamically detects the header row where actual data starts and processes
only the detailed records, skipping any metadata/header information.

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
1. cbom_sharepoint_to_s3: Extract CBOM data from SharePoint and upload to S3
2. cbom_s3_to_snowflake: Load CBOM data from S3 into Snowflake
"""

import datetime
import io
from pathlib import PurePosixPath
from typing import Any, List, Optional

import pandas as pd
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource
from dotenv import load_dotenv
from snowflake.connector.errors import DatabaseError

from dagster import AssetExecutionContext, asset
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
    CBOM_EXPECTED_COLUMNS,
    CBOM_HEADER_KEYWORDS,
    CBOM_S3_BASE_PATH,
    CBOM_SHAREPOINT_ROOT_FOLDER,
    CBOM_SHAREPOINT_ROOT_SUB_FOLDER,
    CBOM_SHAREPOINT_SITE_NAME,
    CBOM_SHEET_NAME,
    CBOM_STAGE_NAME_DETAIL,
    CBOM_TABLE_NAME_DETAIL,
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


def get_current_date_folder_cbom() -> str:
    """Return current date in YYYY-MM-DD format."""
    return datetime.date.today().strftime("%Y-%m-%d")


class CbomFileDef(FileDef):
    """Temporary subclass to safely instantiate FileDef."""

    def __init__(self, path: PurePosixPath):
        """Initialize CbomFileDef with path and extension."""
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "extension", "csv")

    def s3_path_cbom(self):
        """Public Method for CBOM File Def Class"""
        print("This is S3 Path for CBOM")


# ============================================================================
# Helper Functions - Header Detection & Data Cleaning
# ============================================================================


def _detect_header_row_cbom(
    dataframe_cbom: pd.DataFrame, keywords_cbom: List[str]
) -> Optional[int]:
    """Detect the row number where actual data header starts.

    Searches for a row containing any of the specified keywords.
    This handles Excel files with metadata/title rows before the actual data.

    Args:
        dataframe_cbom: DataFrame with all rows (no header assumed)
        keywords_cbom: List of keywords to search for in header row

    Returns:
        int: Row index where header is found, or None if not found
    """
    for row_idx_cbom, row_cbom in dataframe_cbom.iterrows():
        row_values_cbom = [
            str(v).strip() for v in row_cbom.values if pd.notna(v)
        ]
        if any(
            keyword_cbom.lower()
            in [val_cbom.lower() for val_cbom in row_values_cbom]
            for keyword_cbom in keywords_cbom
        ):
            return row_idx_cbom

    return None


def _filter_cbom_columns_cbom(
    df_cbom: pd.DataFrame, context_cbom: AssetExecutionContext
) -> pd.DataFrame:
    """Filter DataFrame to only CBOM expected columns.

    Keeps only columns that exist in CBOM_EXPECTED_COLUMNS.

    Args:
        df_cbom: Input DataFrame
        context_cbom: Dagster asset execution context

    Returns:
        pd.DataFrame: DataFrame with only expected CBOM columns

    Raises:
        Exception: If filtering operation fails
    """
    try:
        available_columns_cbom = [
            col_cbom
            for col_cbom in CBOM_EXPECTED_COLUMNS
            if col_cbom in df_cbom.columns
        ]

        context_cbom.log.info(
            f"CBOM Report | Filtering to "
            f"{len(available_columns_cbom)} CBOM expected columns"
        )

        filtered_df_cbom = df_cbom[available_columns_cbom]

        context_cbom.log.debug(
            f"CBOM Report | Columns kept: {available_columns_cbom}"
        )

        return filtered_df_cbom

    except Exception as e_cbom:
        context_cbom.log.error(
            f"CBOM Report | Error filtering CBOM columns: {e_cbom}",
            exc_info=True,
        )
        raise


def _reorder_columns_with_metadata_last_cbom(
    df_cbom: pd.DataFrame, context_cbom: AssetExecutionContext
) -> pd.DataFrame:
    """Reorder DataFrame columns to put metadata columns at the end.

    Metadata columns: file_name, created_timestamp

    Args:
        df_cbom: Input DataFrame with metadata columns
        context_cbom: Dagster asset execution context

    Returns:
        pd.DataFrame: DataFrame with metadata columns moved to end

    Raises:
        Exception: If reordering operation fails
    """
    try:
        all_columns_cbom = df_cbom.columns.tolist()

        metadata_cols_cbom = ["file_name", "created_timestamp"]

        original_cols_cbom = [
            col_cbom
            for col_cbom in all_columns_cbom
            if col_cbom not in metadata_cols_cbom
        ]
        present_metadata_cols_cbom = [
            col_cbom
            for col_cbom in metadata_cols_cbom
            if col_cbom in all_columns_cbom
        ]

        reordered_columns_cbom = (
            original_cols_cbom + present_metadata_cols_cbom
        )

        df_cbom = df_cbom[reordered_columns_cbom]

        context_cbom.log.info(
            "CBOM Report | ✓ Reordered columns: metadata columns "
            "(file_name, created_timestamp) moved to end"
        )

        return df_cbom

    except Exception as e_cbom:
        context_cbom.log.error(
            f"CBOM Report | Error reordering columns: {e_cbom}",
            exc_info=True,
        )
        raise


# ============================================================================
# Helper Functions - SharePoint to S3
# ============================================================================


def _validate_file_extension_cbom(
    file_cbom: Any, context_cbom: AssetExecutionContext
) -> bool:
    """Validate if file is an Excel file.

    Args:
        file_cbom: SharePoint file object
        context_cbom: Dagster asset execution context

    Returns:
        bool: True if file is Excel format, False otherwise
    """
    if not file_cbom.name.lower().endswith((".xlsx", ".xls")):
        context_cbom.log.debug(
            f"CBOM Report | Skipping file {file_cbom.name} "
            "(not an Excel file)"
        )
        return False
    return True


def _validate_cbom_sheet_exists_cbom(
    xls_cbom: pd.ExcelFile,
    file_name_cbom: str,
    context_cbom: AssetExecutionContext,
) -> bool:
    """Validate if CBOM sheet exists in Excel file.

    Args:
        xls_cbom: pandas ExcelFile object
        file_name_cbom: Name of the file
        context_cbom: Dagster asset execution context

    Returns:
        bool: True if CBOM sheet exists, False otherwise
    """
    if CBOM_SHEET_NAME not in xls_cbom.sheet_names:
        context_cbom.log.warning(
            f"CBOM Report | Skipping {file_name_cbom}: "
            f"'{CBOM_SHEET_NAME}' sheet not found. "
            f"Available sheets: {xls_cbom.sheet_names}"
        )
        return False
    return True


def _read_and_detect_header_cbom(
    xls_cbom: pd.ExcelFile,
    file_name_cbom: str,
    context_cbom: AssetExecutionContext,
) -> Optional[pd.DataFrame]:
    """Read Excel sheet and detect header row.

    Args:
        xls_cbom: pandas ExcelFile object
        file_name_cbom: Name of the file
        context_cbom: Dagster asset execution context

    Returns:
        Optional[pd.DataFrame]: DataFrame starting from detected header row,
        or None if not found

    Raises:
        FileNotFoundError: If sheet cannot be read
    """
    context_cbom.log.info(
        f"CBOM Report | Reading sheet '{CBOM_SHEET_NAME}' "
        f"from {file_name_cbom}"
    )
    temp_df_cbom = pd.read_excel(
        xls_cbom,
        sheet_name=CBOM_SHEET_NAME,
        header=None,
        engine="openpyxl",
    )

    header_row_idx_cbom = _detect_header_row_cbom(
        temp_df_cbom, CBOM_HEADER_KEYWORDS
    )

    if header_row_idx_cbom is None:
        context_cbom.log.warning(
            f"CBOM Report | No header row found in {file_name_cbom}. "
            "Skipping."
        )
        return None

    context_cbom.log.info(
        f"CBOM Report | Detected header row at index: "
        f"{header_row_idx_cbom}"
    )

    details_df_cbom = pd.read_excel(
        xls_cbom,
        sheet_name=CBOM_SHEET_NAME,
        skiprows=range(header_row_idx_cbom),
        header=0,
        engine="openpyxl",
    )

    context_cbom.log.info(
        f"CBOM Report | Read {len(details_df_cbom)} detail records "
        f"from {file_name_cbom}"
    )
    return details_df_cbom


def _convert_to_csv_bytes_cbom(df_cbom: pd.DataFrame) -> io.BytesIO:
    """Convert DataFrame to CSV bytes.

    Args:
        df_cbom: DataFrame to convert

    Returns:
        io.BytesIO: BytesIO object containing CSV data
    """
    csv_bytes_cbom = io.BytesIO(df_cbom.to_csv(index=False).encode())
    return csv_bytes_cbom


def _upload_cbom_file_to_s3_cbom(
    s3_resource_cbom: s3.S3Resource,
    s3_path_cbom: str,
    csv_bytes_cbom: io.BytesIO,
    file_name_cbom: str,
    context_cbom: AssetExecutionContext,
) -> bool:
    """Upload CSV file to S3.

    Args:
        s3_resource_cbom: Dagster S3Resource
        s3_path_cbom: Target S3 path
        csv_bytes_cbom: CSV data as BytesIO
        file_name_cbom: Original file name for logging
        context_cbom: Dagster asset execution context

    Returns:
        bool: True if successful, False otherwise
    """
    try:
        file_def_cbom = CbomFileDef(PurePosixPath(s3_path_cbom))
        upload_to_s3(
            s3_resource_cbom,
            file_def_cbom,
            file_like_object=csv_bytes_cbom,
        )
        context_cbom.log.info(
            f"CBOM Report | ✓ Uploaded {file_name_cbom} to S3 path: "
            f"S3://{BUCKET}/{s3_path_cbom}"
        )
        return True
    except RuntimeError as e_cbom:
        context_cbom.log.error(
            f"CBOM Report | Error uploading {file_name_cbom} to S3: "
            f"{e_cbom}",
            exc_info=True,
        )
        return False


def _process_single_cbom_file_cbom(
    file_cbom: Any,
    s3_resource_cbom: s3.S3Resource,
    current_date_folder_cbom: str,
    context_cbom: AssetExecutionContext,
) -> bool:
    """Process single CBOM Excel file through to S3.

    Processing steps:
    1. Validate file extension
    2. Download file from SharePoint
    3. Read Excel sheet and detect header row
    4. Use clean_dataframe() to clean data and add metadata
    5. Filter to CBOM expected columns
    6. Reorder columns (metadata at end)
    7. Upload to S3

    Args:
        file_cbom: SharePoint file object
        s3_resource_cbom: Dagster S3Resource
        current_date_folder_cbom: Current date in YYYY-MM-DD format
        context_cbom: Dagster asset execution context

    Returns:
        bool: True if successful, False otherwise
    """
    try:
        if not _validate_file_extension_cbom(file_cbom, context_cbom):
            return False

        context_cbom.log.info(
            f"CBOM Report | Processing file: {file_cbom.name}"
        )

        file_stream_cbom = download_sharepoint_file(file_cbom)

        xls_cbom = pd.ExcelFile(file_stream_cbom, engine="openpyxl")

        if not _validate_cbom_sheet_exists_cbom(
            xls_cbom, file_cbom.name, context_cbom
        ):
            return False

        details_df_cbom = _read_and_detect_header_cbom(
            xls_cbom, file_cbom.name, context_cbom
        )
        if details_df_cbom is None:
            return False

        context_cbom.log.info(
            "CBOM Report | Applying clean_dataframe() from util.py..."
        )
        cleaned_df_cbom = clean_dataframe(details_df_cbom, file_cbom.name)

        context_cbom.log.info(
            "CBOM Report | ✓ Applied clean_dataframe(): Removed Unnamed, "
            "cleaned columns, added file_name and created_timestamp"
        )

        filtered_df_cbom = _filter_cbom_columns_cbom(
            cleaned_df_cbom, context_cbom
        )

        reordered_df_cbom = _reorder_columns_with_metadata_last_cbom(
            filtered_df_cbom, context_cbom
        )

        context_cbom.log.info(
            f"CBOM Report | Final columns: {list(reordered_df_cbom.columns)}"
        )

        s3_path_cbom = generate_s3_path(
            CBOM_S3_BASE_PATH,
            CBOM_TABLE_NAME_DETAIL,
            file_cbom.name,
            current_date_folder_cbom,
        )
        context_cbom.log.info(
            f"CBOM Report | Generated S3 Path: {s3_path_cbom}"
        )

        csv_bytes_cbom = _convert_to_csv_bytes_cbom(reordered_df_cbom)

        return _upload_cbom_file_to_s3_cbom(
            s3_resource_cbom,
            s3_path_cbom,
            csv_bytes_cbom,
            file_cbom.name,
            context_cbom,
        )

    except FileNotFoundError as e_cbom:
        context_cbom.log.error(
            f"CBOM Report | FileNotFoundError processing file "
            f"{file_cbom.name}: {e_cbom}",
            exc_info=True,
        )
        return False
    except RuntimeError as e_cbom:
        context_cbom.log.error(
            f"CBOM Report | Unexpected error processing file "
            f"{file_cbom.name}: {e_cbom}",
            exc_info=True,
        )
        return False


def _process_category_cbom_files_cbom(
    category_cbom: Any,
    s3_resource_cbom: s3.S3Resource,
    current_date_folder_cbom: str,
    context_cbom: AssetExecutionContext,
) -> tuple[int, int]:
    """Process all CBOM files in a SharePoint category.

    Args:
        category_cbom: SharePoint category folder
        s3_resource_cbom: Dagster S3Resource
        current_date_folder_cbom: Current date in YYYY-MM-DD format
        context_cbom: Dagster asset execution context

    Returns:
        tuple[int, int]: Tuple of (files_processed, files_skipped)
    """
    files_processed_cbom = 0
    files_skipped_cbom = 0

    try:
        context_cbom.log.info(
            f"CBOM Report | Processing category: {category_cbom.name}"
        )
        files_cbom = get_sharepoint_files(category_cbom)

        if not files_cbom:
            context_cbom.log.warning(
                f"CBOM Report | No files found in category: "
                f"{category_cbom.name}"
            )
            return files_processed_cbom, files_skipped_cbom

        for file_cbom in files_cbom:
            try:
                if _process_single_cbom_file_cbom(
                    file_cbom,
                    s3_resource_cbom,
                    current_date_folder_cbom,
                    context_cbom,
                ):
                    files_processed_cbom += 1
                else:
                    files_skipped_cbom += 1

            except FileNotFoundError as e_cbom:
                context_cbom.log.error(
                    f"CBOM Report | FileNotFoundError processing file "
                    f"{file_cbom.name} in category {category_cbom.name}: "
                    f"{e_cbom}",
                    exc_info=True,
                )
                files_skipped_cbom += 1

    except RuntimeError as e_cbom:
        context_cbom.log.error(
            f"CBOM Report | RuntimeError processing category "
            f"{category_cbom.name}: {e_cbom}",
            exc_info=True,
        )

    return files_processed_cbom, files_skipped_cbom


# ============================================================================
# Main Asset: cbom_sharepoint_to_s3
# ============================================================================


@asset
def cbom_sharepoint_to_s3(
    context: AssetExecutionContext, s3_resource: s3.S3Resource
) -> None:
    """Extract CBOM detail records from SharePoint and load to S3.

    Processing Steps:
    1. Connect to SharePoint CBOM folder
    2. For each file:
       a. Validate it's an Excel file
       b. Download from SharePoint
       c. Detect header row dynamically (where Item No. starts)
       d. Skip rows before header (metadata/titles)
       e. Read and process only detail records
       f. Use clean_dataframe() to clean columns and add metadata
       g. Filter to CBOM expected columns
       h. Reorder columns (metadata at end)
       i. Upload cleaned data to S3

    Metadata Columns (at END):
    - file_name: Name of the SharePoint file being loaded
    - created_timestamp: Timestamp when data was pulled (YYYY-MM-DD HH:MM:SS)

    Args:
        context: Dagster asset execution context
        s3_resource: Dagster S3Resource for S3 operations

    Returns:
        None - Uploads files to S3 as side effect
    """
    load_dotenv()
    current_date_folder_cbom = get_current_date_folder_cbom()

    context.log.info("=" * 80)
    context.log.info("CBOM Report | STARTING CBOM EXTRACTION")
    context.log.info("=" * 80)
    context.log.info(
        "CBOM Report | Using clean_dataframe() from util.py for "
        "data cleaning"
    )
    context.log.info(
        "CBOM Report | Metadata columns (at END): file_name, "
        "created_timestamp"
    )

    helper_cbom = get_cat_sharepoint_helper(
        context,
        site_name=CBOM_SHAREPOINT_SITE_NAME,
        root_folder_name=CBOM_SHAREPOINT_ROOT_FOLDER,
        sub_folder=CBOM_SHAREPOINT_ROOT_SUB_FOLDER,
    )

    total_files_processed_cbom = 0
    total_files_skipped_cbom = 0

    for category_cbom in helper_cbom.category_folders:
        (
            processed_cbom,
            skipped_cbom,
        ) = _process_category_cbom_files_cbom(
            category_cbom, s3_resource, current_date_folder_cbom, context
        )
        total_files_processed_cbom += processed_cbom
        total_files_skipped_cbom += skipped_cbom

    context.log.info("=" * 80)
    context.log.info("CBOM Report | CBOM EXTRACTION SUMMARY")
    context.log.info("=" * 80)
    context.log.info(
        f"CBOM Report | Total files processed: "
        f"{total_files_processed_cbom}"
    )
    context.log.info(
        f"CBOM Report | Total files skipped: {total_files_skipped_cbom}"
    )
    context.log.info("=" * 80)


# ============================================================================
# Helper Functions - S3 to Snowflake
# ============================================================================


def _setup_cbom_snowflake_stage_and_formats_cbom(
    stage_params_cbom: StageParams,
    file_format_params_cbom: FileFormatParams,
    context_cbom: AssetExecutionContext,
) -> bool:
    """Create Snowflake stage and file formats.

    Args:
        stage_params_cbom: Parameters for stage creation
        file_format_params_cbom: Parameters for file format creation
        context_cbom: Dagster asset execution context

    Returns:
        bool: True if successful, False otherwise
    """
    try:
        context_cbom.log.info("CBOM Report | Creating Snowflake stage...")
        create_stage_in_snowflake(stage_params_cbom)

        context_cbom.log.info("CBOM Report | Creating file formats...")
        create_file_formats(file_format_params_cbom)

        context_cbom.log.info(
            "CBOM Report | ✓ Snowflake stage and file formats "
            "created successfully"
        )
        return True
    except (DatabaseError, RuntimeError) as e_cbom:
        context_cbom.log.error(
            f"CBOM Report | Error creating stage/formats: {e_cbom}",
            exc_info=True,
        )
        return False


def _build_cbom_table_params_cbom(
    current_date_folder_cbom: str,
    context_cbom: AssetExecutionContext,
    connection_cbom: Any,
) -> TableParams:
    """Build parameters for CBOM table creation.

    Args:
        current_date_folder_cbom: Current date in YYYY-MM-DD format
        context_cbom: Dagster asset execution context
        connection_cbom: Snowflake connection object

    Returns:
        TableParams: TableParams object configured for CBOM table
    """
    full_s3_path_cbom = (
        f"{CBOM_S3_BASE_PATH}/"
        f"{sanitize_name(CBOM_TABLE_NAME_DETAIL)}/"
        f"{current_date_folder_cbom}"
    )

    return TableParams(
        context=context_cbom,
        connection=connection_cbom,
        category_name=CBOM_TABLE_NAME_DETAIL,
        stage_name=CBOM_STAGE_NAME_DETAIL,
        parse_format=PARSE_HEADER_FILE_FORMAT,
        skip_format=SKIP_HEADER_FILE_FORMAT,
        full_s3_path=full_s3_path_cbom,
        date_folder=current_date_folder_cbom,
        report_name="CBOM",
    )


def _load_cbom_to_snowflake_cbom(
    table_params_cbom: TableParams,
    s3_resource_cbom: s3.S3Resource,
    context_cbom: AssetExecutionContext,
) -> bool:
    """Load CBOM data from S3 to Snowflake.

    Args:
        table_params_cbom: Parameters for table creation
        s3_resource_cbom: Dagster S3Resource
        context_cbom: Dagster asset execution context

    Returns:
        bool: True if successful, False otherwise
    """
    try:
        context_cbom.log.info(
            f"CBOM Report | Creating detail table from S3 path: "
            f"{table_params_cbom.full_s3_path}"
        )
        create_table_from_all_file(table_params_cbom, s3_resource_cbom)

        context_cbom.log.info(
            f"CBOM Report | ✓ Table '{CBOM_TABLE_NAME_DETAIL}' "
            "created successfully with metadata columns "
            "(file_name, created_timestamp at END)"
        )
        return True
    except RuntimeError as e_cbom:
        context_cbom.log.error(
            f"CBOM Report | Error loading CBOM data: {e_cbom}",
            exc_info=True,
        )
        return False


# ============================================================================
# Main Asset: cbom_s3_to_snowflake
# ============================================================================


@asset(deps=["cbom_sharepoint_to_s3"])
def cbom_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """Load CBOM detail records from S3 into Snowflake.

    Processing Steps:
    1. Connect to Snowflake using SnowflakeResource
    2. Create S3 stage for data transfer
    3. Create file formats for CSV parsing
    4. Create and load Snowflake table from S3 files
    5. Table includes metadata columns at end: file_name, created_timestamp

    Args:
        context: Dagster asset execution context
        s3_resource: Dagster S3Resource for S3 operations
        snowflake: Dagster SnowflakeResource for Snowflake connection

    Returns:
        None - Loads data into Snowflake as side effect
    """
    load_dotenv()
    current_date_folder_cbom = get_current_date_folder_cbom()

    logger_cbom = get_logger()

    context.log.info("=" * 80)
    context.log.info("CBOM Report | STARTING CBOM S3 TO SNOWFLAKE LOAD")
    context.log.info("=" * 80)

    with snowflake.get_connection() as connection_cbom:
        set_database_and_schema(
            connection_cbom,
            logger_cbom,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )

        context.log.info(
            f"CBOM Report | Connected to Snowflake: "
            f"{APAC_SNOWFLAKE_DATABASE}.{APAC_SNOWFLAKE_SCHEMA}"
        )

        log_current_db_info(connection_cbom, context)
        context.log.info(
            "CBOM Report | Starting CBOM S3 → Snowflake load process"
        )
        context.log.info(
            f"CBOM Report | Loading from S3 base path: {CBOM_S3_BASE_PATH}"
        )
        context.log.info(
            "CBOM Report | Table includes metadata columns "
            "(file_name, created_timestamp at END)"
        )

        try:
            stage_params_cbom = StageParams(
                logger=logger_cbom,
                s3_resource=s3_resource,
                connection=connection_cbom,
                stage_name=CBOM_STAGE_NAME_DETAIL,
                s3_path=CBOM_S3_BASE_PATH,
            )

            file_format_params_cbom = FileFormatParams(
                context=context,
                connection=connection_cbom,
                parse_format=PARSE_HEADER_FILE_FORMAT,
                skip_format=SKIP_HEADER_FILE_FORMAT,
            )

            if not _setup_cbom_snowflake_stage_and_formats_cbom(
                stage_params_cbom, file_format_params_cbom, context
            ):
                context.log.error(
                    "CBOM Report | Failed to setup Snowflake stage and "
                    "formats"
                )
                return

            table_params_cbom = _build_cbom_table_params_cbom(
                current_date_folder_cbom, context, connection_cbom
            )

            if not _load_cbom_to_snowflake_cbom(
                table_params_cbom, s3_resource, context
            ):
                context.log.error(
                    "CBOM Report | Failed to load CBOM data to Snowflake"
                )
                return

            context.log.info(
                "CBOM Report | ✓ CBOM S3 to Snowflake load completed "
                "successfully"
            )
            context.log.info("=" * 80)

        except (DatabaseError, RuntimeError) as e_cbom:
            context.log.error(
                f"CBOM Report | Error during CBOM S3 → Snowflake "
                f"process: {e_cbom}",
                exc_info=True,
            )
            raise
