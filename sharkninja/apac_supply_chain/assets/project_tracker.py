"""Centralized Project Tracker DAGster assets to migrate data from SharePoint to S3.


This module handles the extraction of any file with the prefix "All Projects Tracker V1.xlsx"
from the "Trackers" folder in the APAC Engineering Progress Hub SharePoint site.

Processing Logic:
- Reads the "Combined" sheet from the Excel file.
- Skips the first row of the sheet.
- Cleans the data using a custom cleaning logic and then uses clean_dataframe() for standardization.
- Adds metadata columns (file_name, created_timestamp) at the end.
- Uploads the processed data as a CSV to S3.

The S3 to Snowflake asset then loads this data into the `centralized_project_tracker` table.

Dagster Assets:
1. project_tracker_sharepoint_to_s3: Extracts project tracker data from SharePoint to S3.
2. project_tracker_s3_to_snowflake: Loads project tracker data from S3 to Snowflake.
"""

import datetime
import io
from pathlib import PurePosixPath
from typing import Any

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
    PROJECT_TRACKER_FILE_NAME,
    PROJECT_TRACKER_ROOT_FOLDER,
    PROJECT_TRACKER_S3_BASE_PATH,
    PROJECT_TRACKER_SHAREPOINT_SITE_NAME,
    PROJECT_TRACKER_SHEET_NAME,
    PROJECT_TRACKER_STAGE_NAME,
    PROJECT_TRACKER_TABLE_NAME,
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


def get_current_date_folder_project_tracker() -> str:
    """Return current date in YYYY-MM-DD format."""
    return datetime.date.today().strftime("%Y-%m-%d")


class ProjectTrackerFileDef(FileDef):
    """Temporary subclass to safely instantiate FileDef for Project Tracker."""

    def __init__(self, path: PurePosixPath):
        """Initialize ProjectTrackerFileDef with path and extension."""
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "extension", "csv")

    def s3_path_project_tracker(self):
        """Public function for project tracker File Def Class"""
        print("This is S3 Path for project tracker")


def _get_sharepoint_folder_project_tracker(
    context: AssetExecutionContext,
) -> Any:
    """Access the SharePoint folder where the project tracker is located."""
    try:
        context.log.info("Project Tracker | Connecting to SharePoint...")
        sharepoint = get_sharepoint_resource(context)
        site = get_sharepoint_site(
            context, sharepoint, PROJECT_TRACKER_SHAREPOINT_SITE_NAME
        )
        documents = site.lists["Documents"]
        root_folders = documents.drive.root.get_folders().execute_query()
        root_folder = next(
            (f for f in root_folders if f.name == PROJECT_TRACKER_ROOT_FOLDER),
            None,
        )
        if not root_folder:
            raise ValueError(
                f"Root folder '{PROJECT_TRACKER_ROOT_FOLDER}' not found."
            )
        context.log.info("Project Tracker | ✓ SharePoint folder accessed.")
        return root_folder
    except (ValueError, RuntimeError) as e:
        context.log.error(
            f"Project Tracker | Error accessing SharePoint folder: {e}",
            exc_info=True,
        )
        raise


def _get_file_from_folder_project_tracker(
    folder: Any, context: AssetExecutionContext
) -> Any:
    """Get the specific project tracker file from the folder."""
    files = folder.get_files().execute_query()
    # List all files with the prefix
    matching_files = [
        f for f in files if f.name.startswith(PROJECT_TRACKER_FILE_NAME)
    ]
    if matching_files:
        context.log.info(
            "Project Tracker | Files with prefix '%s' in '%s': %s",
            PROJECT_TRACKER_FILE_NAME,
            PROJECT_TRACKER_ROOT_FOLDER,
            [f.name for f in matching_files],
        )
    else:
        context.log.info(
            "Project Tracker | No files with prefix '%s' found in '%s'. All files: %s",
            PROJECT_TRACKER_FILE_NAME,
            PROJECT_TRACKER_ROOT_FOLDER,
            [f.name for f in files],
        )
    # Find the first file whose name starts with the prefix PROJECT_TRACKER_FILE_NAME
    tracker_file = matching_files[0] if matching_files else None
    if not tracker_file:
        context.log.warning(
            "Project Tracker file with prefix '%s' not found in %s.",
            PROJECT_TRACKER_FILE_NAME,
            PROJECT_TRACKER_ROOT_FOLDER,
        )
    return tracker_file


def _download_and_parse_excel_project_tracker(
    file: Any, context: AssetExecutionContext
) -> pd.DataFrame:
    """Download and parse the Excel file from SharePoint."""
    try:
        context.log.info(f"Project Tracker | Downloading file: {file.name}")
        file_stream = download_sharepoint_file(file)
        xls = pd.ExcelFile(file_stream, engine="openpyxl")

        if PROJECT_TRACKER_SHEET_NAME not in xls.sheet_names:
            context.log.warning(
                f"Project Tracker {file.name}: {PROJECT_TRACKER_SHEET_NAME} sheet not found."
            )
            return None

        df = pd.read_excel(
            xls,
            sheet_name=PROJECT_TRACKER_SHEET_NAME,
            engine="openpyxl",
            skiprows=1,
        )
        context.log.info(
            f"Project Tracker | ✓ Downloaded & parsed {file.name}: {len(df)} rows"
        )
        return df
    except (FileNotFoundError, RuntimeError) as e:
        context.log.error(
            f"Project Tracker | Error downloading/parsing file {file.name}: {e}",
            exc_info=True,
        )
        return None


def _clean_and_transform_df_project_tracker(
    df: pd.DataFrame, file_name: str, context: AssetExecutionContext
) -> pd.DataFrame:
    """Clean and transform the DataFrame."""
    context.log.info("Project Tracker | Cleaning DataFrame...")
    df.columns = df.columns.astype(str)
    df = df.loc[:, ~df.columns.str.contains("^Unnamed")]
    df = clean_dataframe(df, file_name)
    context.log.info("Project Tracker | ✓ DataFrame cleaned.")
    return df


def _convert_to_csv_bytes_project_tracker(df: pd.DataFrame) -> io.BytesIO:
    """Convert DataFrame to CSV bytes."""
    return io.BytesIO(df.to_csv(index=False).encode())


def _upload_file_to_s3_project_tracker(
    s3_resource: s3.S3Resource,
    s3_path: str,
    csv_bytes: io.BytesIO,
    file_name: str,
    context: AssetExecutionContext,
) -> bool:
    """Upload CSV file to S3."""
    try:
        file_def = ProjectTrackerFileDef(PurePosixPath(s3_path))
        upload_to_s3(s3_resource, file_def, file_like_object=csv_bytes)
        context.log.info(
            f"Project Tracker | ✓ Uploaded {file_name} to S3 path: s3://{BUCKET}/{s3_path}"
        )
        return True
    except RuntimeError as e:
        context.log.error(
            f"Project Tracker | Error uploading {file_name} to S3: {e}",
            exc_info=True,
        )
        return False


@asset
def project_tracker_sharepoint_to_s3(
    context: AssetExecutionContext, s3_resource: s3.S3Resource
):
    """Extracts project tracker data from SharePoint and uploads it to S3."""
    load_dotenv()
    context.log.info("Project Tracker | STARTING SharePoint to S3 extraction.")
    current_date_folder = get_current_date_folder_project_tracker()

    try:
        folder = _get_sharepoint_folder_project_tracker(context)
        tracker_file = _get_file_from_folder_project_tracker(folder, context)
        context.log.info(
            "Project Tracker | Found file: %s",
            tracker_file.name if tracker_file else "None",
        )
        if not tracker_file:
            return

        df = _download_and_parse_excel_project_tracker(tracker_file, context)
        if df is None:
            return

        cleaned_df = _clean_and_transform_df_project_tracker(
            df, tracker_file.name, context
        )

        s3_path = generate_s3_path(
            PROJECT_TRACKER_S3_BASE_PATH,
            PROJECT_TRACKER_TABLE_NAME,
            tracker_file.name,
            current_date_folder,
        )

        csv_bytes = _convert_to_csv_bytes_project_tracker(cleaned_df)
        _upload_file_to_s3_project_tracker(
            s3_resource, s3_path, csv_bytes, tracker_file.name, context
        )

        context.log.info(
            "Project Tracker | FINISHED SharePoint to S3 extraction."
        )

    except (FileNotFoundError, RuntimeError, ValueError) as e:
        context.log.error(
            f"Project Tracker | Failed during SharePoint to S3 extraction: {e}",
            exc_info=True,
        )
        raise


def _setup_snowflake_stage_and_formats_project_tracker(
    stage_params: StageParams,
    file_format_params: FileFormatParams,
    context: AssetExecutionContext,
) -> bool:
    """Create Snowflake stage and file formats for project tracker."""
    try:
        context.log.info(
            "Project Tracker | Creating Snowflake stage and file formats..."
        )
        create_stage_in_snowflake(stage_params)
        create_file_formats(file_format_params)
        context.log.info(
            "Project Tracker | ✓ Snowflake stage and file formats created."
        )
        return True
    except (DatabaseError, RuntimeError) as e:
        context.log.error(
            f"Project Tracker | Error creating stage/formats: {e}",
            exc_info=True,
        )
        return False


def _build_table_params_project_tracker(
    current_date_folder: str, context: AssetExecutionContext, connection: Any
) -> TableParams:
    """Build parameters for project tracker table creation."""
    full_s3_path = (
        f"{PROJECT_TRACKER_S3_BASE_PATH}/"
        f"{PROJECT_TRACKER_TABLE_NAME}/"
        f"{current_date_folder}"
    )
    return TableParams(
        context=context,
        connection=connection,
        category_name=PROJECT_TRACKER_TABLE_NAME,
        stage_name=PROJECT_TRACKER_STAGE_NAME,
        parse_format=PARSE_HEADER_FILE_FORMAT,
        skip_format=SKIP_HEADER_FILE_FORMAT,
        full_s3_path=full_s3_path,
        date_folder=current_date_folder,
        report_name="PROJECT_TRACKER",
    )


def _load_to_snowflake_project_tracker(
    table_params: TableParams,
    s3_resource: s3.S3Resource,
    context: AssetExecutionContext,
) -> bool:
    """Load project tracker data from S3 to Snowflake."""
    try:
        context.log.info(
            f"Project Tracker | Creating table from S3 path: {table_params.full_s3_path}"
        )
        create_table_from_all_file(table_params, s3_resource)
        context.log.info(
            f"Project Tracker | ✓ Table '{PROJECT_TRACKER_TABLE_NAME}' created successfully."
        )
        return True
    except RuntimeError as e:
        context.log.error(
            f"Project Tracker | Error loading data to Snowflake: {e}",
            exc_info=True,
        )
        return False


@asset(deps=["project_tracker_sharepoint_to_s3"])
def project_tracker_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
):
    """Loads project tracker data from S3 into Snowflake."""
    load_dotenv()
    logger = get_logger()
    current_date_folder = get_current_date_folder_project_tracker()
    context.log.info("Project Tracker | STARTING S3 to Snowflake load.")

    with snowflake.get_connection() as connection:
        set_database_and_schema(
            connection, logger, APAC_SNOWFLAKE_DATABASE, APAC_SNOWFLAKE_SCHEMA
        )
        log_current_db_info(connection, context)

        try:
            stage_params = StageParams(
                logger=logger,
                s3_resource=s3_resource,
                connection=connection,
                stage_name=PROJECT_TRACKER_STAGE_NAME,
                s3_path=PROJECT_TRACKER_S3_BASE_PATH,
            )
            file_format_params = FileFormatParams(
                context=context,
                connection=connection,
                parse_format=PARSE_HEADER_FILE_FORMAT,
                skip_format=SKIP_HEADER_FILE_FORMAT,
            )

            if not _setup_snowflake_stage_and_formats_project_tracker(
                stage_params, file_format_params, context
            ):
                return

            table_params = _build_table_params_project_tracker(
                current_date_folder, context, connection
            )

            if not _load_to_snowflake_project_tracker(
                table_params, s3_resource, context
            ):
                return

            context.log.info(
                "Project Tracker | FINISHED S3 to Snowflake load."
            )

        except (DatabaseError, RuntimeError) as e:
            context.log.error(
                f"Project Tracker | Error during S3 to Snowflake load: {e}",
                exc_info=True,
            )
            raise
