"""FPO history DAGster assets to migrate data from SharePoint to S3 to Snowflake."""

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
    FPO_DAILY_EXPECTED_COLUMNS,
    FPO_HISTORY_FILE_NAME_PREFIX,
    FPO_HISTORY_FILE_SUB_FOLDER,
    FPO_HISTORY_S3_BASE_PATH,
    FPO_HISTORY_STAGE_NAME,
    FPO_HISTORY_TABLE_NAME,
    FPO_SHAREPOINT_ROOT_FOLDER,
    FPO_SHAREPOINT_ROOT_SUB_FOLDER,
    FPO_SHAREPOINT_SITE_NAME,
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
    get_logger,
    get_sharepoint_resource,
    get_sharepoint_site,
    log_current_db_info,
    set_database_and_schema,
)
from sharkninja.common.constants import BUCKET
from sharkninja.common.division import FileDef
from sharkninja.common.utils import upload_to_s3

# Constants
FPO_SHEETS_TO_READ = ["2019", "2020", "2021", "2022", "2023", "2024", "2025"]
FPO_2025OLD_SHEET_NAME = "RAW DATA"
METADATA_COLS = ["file_name", "sheet_name", "created_timestamp"]


def _align_columns_with_schema(
    df: pd.DataFrame, context: AssetExecutionContext
) -> pd.DataFrame:
    """Align dataframe columns with expected schema, preserving sheet_name."""
    expected_cols = FPO_DAILY_EXPECTED_COLUMNS
    sheet_name_present = "sheet_name" in df.columns

    actual_cols = set(df.columns)
    if sheet_name_present:
        actual_cols.discard("sheet_name")

    missing_cols = set(expected_cols) - actual_cols
    extra_cols = actual_cols - set(expected_cols)

    context.log.info(
        f"Column alignment: {len(expected_cols)} expected, "
        f"{len(actual_cols)} found"
        + (" + sheet_name" if sheet_name_present else "")
    )

    for col in missing_cols:
        df[col] = None
    if missing_cols:
        context.log.info(f"Added {len(missing_cols)} missing columns as NULL")

    if extra_cols:
        df = df.drop(columns=list(extra_cols))
        context.log.info(f"Removed {len(extra_cols)} extra columns")

    final_cols = expected_cols + (["sheet_name"] if sheet_name_present else [])
    return df[final_cols]


class FpoHistoryFileDef(FileDef):  # pylint: disable=too-few-public-methods
    """File definition for FPO history CSV files."""

    def __init__(self, path: PurePosixPath) -> None:
        """Initialize with path and CSV extension."""
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "extension", "csv")


def _get_sharepoint_folder(
    context: AssetExecutionContext, subfolder: str = ""
) -> Any:
    """Access SharePoint folder."""
    try:
        sharepoint = get_sharepoint_resource(context)
        site = get_sharepoint_site(
            context, sharepoint, FPO_SHAREPOINT_SITE_NAME
        )
        documents = site.lists["Documents"]

        root_folders = documents.drive.root.get_folders().execute_query()
        root_folder = next(
            (f for f in root_folders if f.name == FPO_SHAREPOINT_ROOT_FOLDER),
            None,
        )

        if not root_folder:
            raise ValueError(
                f"Root folder '{FPO_SHAREPOINT_ROOT_FOLDER}' not found"
            )

        folder = (
            root_folder.get_by_path(FPO_SHAREPOINT_ROOT_SUB_FOLDER)
            .get()
            .execute_query()
        )

        if subfolder:
            folder = folder.get_by_path(subfolder).get().execute_query()
            context.log.info(
                f"Accessed folder: {FPO_SHAREPOINT_ROOT_SUB_FOLDER}/{subfolder}"
            )
        else:
            context.log.info(
                f"Accessed folder: {FPO_SHAREPOINT_ROOT_SUB_FOLDER}"
            )

        return folder
    except (ValueError, RuntimeError) as e:
        context.log.error(f"Error accessing SharePoint: {e}", exc_info=True)
        raise


def _get_files_from_folder(
    context: AssetExecutionContext, folder: Any, folder_name: str
) -> List[Any]:
    """Get all files from SharePoint folder."""
    try:
        files = folder.get_files().execute_query()
        context.log.info(f"Found {len(files)} files in {folder_name}")
        return files
    except RuntimeError as e:
        context.log.error(
            f"Error retrieving files from {folder_name}: {e}", exc_info=True
        )
        raise


def _filter_files_by_prefix(
    files: List[Any], context: AssetExecutionContext
) -> Tuple[List[Any], int]:
    """Filter files by Historical FPO prefix."""
    filtered = [
        f for f in files if f.name.startswith(FPO_HISTORY_FILE_NAME_PREFIX)
    ]
    skipped = len(files) - len(filtered)
    context.log.info(
        f"Filtered: {len(filtered)} matched prefix, {skipped} skipped"
    )
    return filtered, skipped


def _read_excel_sheets(
    file: Any, context: AssetExecutionContext, is_from_fpo_2025old: bool
) -> Tuple[bool, pd.DataFrame, int]:
    """Read specified sheets from Excel file."""
    try:
        file_stream = download_sharepoint_file(file)
        xls = pd.ExcelFile(file_stream, engine="openpyxl")
        all_sheets = xls.sheet_names

        if is_from_fpo_2025old:
            sheets_to_read = [
                s for s in all_sheets if s == FPO_2025OLD_SHEET_NAME
            ]
            sheet_value = "2025"
        else:
            sheets_to_read = [s for s in all_sheets if s in FPO_SHEETS_TO_READ]
            sheet_value = None

        if not sheets_to_read:
            context.log.warning(f"No matching sheets in {file.name}")
            return False, pd.DataFrame(), 0

        context.log.info(
            f"Reading {len(sheets_to_read)} sheets from {file.name}"
        )

        combined_df = pd.DataFrame()
        total_rows = 0

        for sheet_name in sheets_to_read:
            df = pd.read_excel(xls, sheet_name=sheet_name, engine="openpyxl")
            rows = len(df)
            total_rows += rows

            df["sheet_name"] = sheet_value if sheet_value else sheet_name
            if not combined_df.empty:
                combined_df = pd.concat([combined_df, df], ignore_index=True)
            else:
                combined_df = df

        context.log.info(f"Read {total_rows} rows from {file.name}")
        return True, combined_df, total_rows

    except (FileNotFoundError, RuntimeError) as e:
        context.log.error(f"Error reading {file.name}: {e}", exc_info=True)
        return False, pd.DataFrame(), 0


def _reorder_metadata_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Move metadata columns to end."""
    all_cols = df.columns.tolist()
    data_cols = [c for c in all_cols if c not in METADATA_COLS]
    meta_cols = [c for c in METADATA_COLS if c in all_cols]
    return df[data_cols + meta_cols]


def _upload_to_s3(
    s3_resource: s3.S3Resource,
    df: pd.DataFrame,
    file_name: str,
    date_folder: str,
    context: AssetExecutionContext,
) -> bool:
    """Convert DataFrame to CSV and upload to S3."""
    try:
        s3_path = generate_s3_path(
            FPO_HISTORY_S3_BASE_PATH,
            FPO_HISTORY_TABLE_NAME,
            file_name,
            date_folder,
        )
        csv_bytes = io.BytesIO(df.to_csv(index=False).encode())
        file_def = FpoHistoryFileDef(PurePosixPath(s3_path))
        upload_to_s3(s3_resource, file_def, file_like_object=csv_bytes)
        context.log.info(f"Uploaded {file_name} to S3://{BUCKET}/{s3_path}")
        return True
    except RuntimeError as e:
        context.log.error(f"Error uploading {file_name}: {e}", exc_info=True)
        return False


def _process_file(
    file: Any,
    s3_resource: s3.S3Resource,
    date_folder: str,
    context: AssetExecutionContext,
    is_from_fpo_2025old: bool = False,
) -> bool:
    """Process single Excel file to S3."""
    try:
        if not file.name.lower().endswith((".xlsx", ".xls", ".xlsm")):
            return False

        source = "FPO_2025Old" if is_from_fpo_2025old else "main folder"
        context.log.info(f"Processing {file.name} from {source}")

        success, df, _ = _read_excel_sheets(file, context, is_from_fpo_2025old)
        if not success:
            return False

        df = clean_dataframe(df, file.name)
        df = _align_columns_with_schema(df, context)
        df = clean_dataframe(df, file.name)
        df = _align_columns_with_schema(df, context)
        df = _reorder_metadata_columns(df)

        return _upload_to_s3(s3_resource, df, file.name, date_folder, context)

    except RuntimeError as e:
        context.log.error(f"Error processing {file.name}: {e}")
        return False


def _process_files(
    files: List[Any],
    s3_resource: s3.S3Resource,
    date_folder: str,
    context: AssetExecutionContext,
    is_from_fpo_2025old: bool = False,
) -> Tuple[int, int]:
    """Process multiple files."""
    processed, skipped = 0, 0
    for file in files:
        if _process_file(
            file, s3_resource, date_folder, context, is_from_fpo_2025old
        ):
            processed += 1
        else:
            skipped += 1
    return processed, skipped


@asset
def fpo_sharepoint_to_s3(
    context: AssetExecutionContext, s3_resource: s3.S3Resource
) -> None:
    """Extract FPO history data from SharePoint and upload to S3."""
    load_dotenv()
    date_folder = datetime.date.today().strftime("%Y-%m-%d")

    context.log.info("=" * 80)
    context.log.info("STARTING FPO HISTORY EXTRACTION")
    context.log.info(f"Site: {FPO_SHAREPOINT_SITE_NAME}")
    context.log.info(f"Main folder sheets: {FPO_SHEETS_TO_READ}")
    context.log.info(f"FPO_2025Old sheet: {FPO_2025OLD_SHEET_NAME}")
    context.log.info("=" * 80)

    try:
        # Get files from main folder
        main_folder = _get_sharepoint_folder(context)
        main_files = _get_files_from_folder(context, main_folder, "main")
        filtered_main, _ = _filter_files_by_prefix(main_files, context)
        fpo_2025old_folder = _get_sharepoint_folder(
            context, FPO_HISTORY_FILE_SUB_FOLDER
        )
        fpo_2025old_files = _get_files_from_folder(
            context, fpo_2025old_folder, "FPO_2025Old"
        )

        # Process files
        context.log.info("Processing main folder files...")
        processed_main, failed_main = _process_files(
            filtered_main, s3_resource, date_folder, context, False
        )

        context.log.info("Processing FPO_2025Old files...")
        processed_2025, failed_2025 = _process_files(
            fpo_2025old_files, s3_resource, date_folder, context, True
        )

        # Summary
        context.log.info("=" * 80)
        context.log.info("SUMMARY:")
        context.log.info(
            f"Main folder: {len(main_files)} total, {len(filtered_main)} filtered"
        )
        context.log.info(
            f"Main processed: {processed_main}, failed: {failed_main}"
        )
        context.log.info(f"FPO_2025Old: {len(fpo_2025old_files)} files")
        context.log.info(
            f"FPO_2025Old processed: {processed_2025}, failed: {failed_2025}"
        )
        context.log.info(f"Total processed: {processed_main + processed_2025}")
        context.log.info("=" * 80)

    except (FileNotFoundError, RuntimeError, ValueError) as e:
        context.log.error(f"Error in SharePoint to S3: {e}", exc_info=True)
        raise


def _setup_snowflake_resources(
    stage_params: StageParams,
    file_format_params: FileFormatParams,
    context: AssetExecutionContext,
) -> bool:
    """Create Snowflake stage and file formats."""
    try:
        context.log.info("Creating Snowflake stage and file formats...")
        create_stage_in_snowflake(stage_params)
        create_file_formats(file_format_params)
        context.log.info("✓ Snowflake resources created")
        return True
    except (DatabaseError, RuntimeError) as e:
        context.log.error(
            f"Error creating Snowflake resources: {e}", exc_info=True
        )
        return False


def _build_table_params(
    date_folder: str, context: AssetExecutionContext, connection: Any
) -> TableParams:
    """Build table parameters for loading."""
    full_s3_path = (
        f"{FPO_HISTORY_S3_BASE_PATH}/{FPO_HISTORY_TABLE_NAME}/{date_folder}"
    )
    return TableParams(
        context=context,
        connection=connection,
        category_name=FPO_HISTORY_TABLE_NAME,
        stage_name=FPO_HISTORY_STAGE_NAME,
        parse_format=PARSE_HEADER_FILE_FORMAT,
        skip_format=SKIP_HEADER_FILE_FORMAT,
        full_s3_path=full_s3_path,
        date_folder=date_folder,
        report_name="FPO_HISTORY",
    )


def _load_to_snowflake(
    table_params: TableParams,
    s3_resource: s3.S3Resource,
    context: AssetExecutionContext,
) -> bool:
    """Load data from S3 to Snowflake."""
    try:
        context.log.info(f"Loading from S3: {table_params.full_s3_path}")
        create_table_from_all_file(table_params, s3_resource)
        context.log.info(
            f"✓ Table '{FPO_HISTORY_TABLE_NAME}' created successfully"
        )
        return True
    except RuntimeError as e:
        context.log.error(f"Error loading to Snowflake: {e}", exc_info=True)
        return False


@asset(deps=["fpo_sharepoint_to_s3"])
def fpo_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """Load FPO history data from S3 into Snowflake."""
    load_dotenv()
    date_folder = datetime.date.today().strftime("%Y-%m-%d")
    logger = get_logger()

    context.log.info("=" * 80)
    context.log.info("STARTING FPO HISTORY S3 TO SNOWFLAKE LOAD")
    context.log.info(
        f"Database: {APAC_SNOWFLAKE_DATABASE}.{APAC_SNOWFLAKE_SCHEMA}"
    )
    context.log.info(f"Table: {FPO_HISTORY_TABLE_NAME}")
    context.log.info("=" * 80)

    with snowflake.get_connection() as fpo_connection:
        set_database_and_schema(
            fpo_connection,
            logger,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )
        log_current_db_info(fpo_connection, context)

        try:
            stage_params = StageParams(
                logger=logger,
                s3_resource=s3_resource,
                connection=fpo_connection,
                stage_name=FPO_HISTORY_STAGE_NAME,
                s3_path=FPO_HISTORY_S3_BASE_PATH,
            )

            file_format_params = FileFormatParams(
                context=context,
                connection=fpo_connection,
                parse_format=PARSE_HEADER_FILE_FORMAT,
                skip_format=SKIP_HEADER_FILE_FORMAT,
            )

            if not _setup_snowflake_resources(
                stage_params, file_format_params, context
            ):
                return

            table_params = _build_table_params(
                date_folder, context, fpo_connection
            )

            if not _load_to_snowflake(table_params, s3_resource, context):
                return

            context.log.info("✓ FPO History load completed successfully")
            context.log.info("=" * 80)

        except (DatabaseError, RuntimeError) as e:
            context.log.error(f"Error during load: {e}", exc_info=True)
            raise
