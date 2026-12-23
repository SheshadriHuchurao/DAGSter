"""Utility functions for the APAC supply chain project."""

import datetime
import logging
import os
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import pandas as pd
from dagster_aws.s3 import S3Resource
from dotenv import load_dotenv
from snowflake.connector.errors import DatabaseError, ProgrammingError

from dagster import AssetExecutionContext
from sharkninja.apac_supply_chain import constants
from sharkninja.apac_supply_chain.resources.etl import (
    copy_into_table,
    create_file_format,
    create_table_using_infer_schema_parse_columns,
    create_table_with_columns,
)
from sharkninja.apac_supply_chain.resources.utils_dataframe import (
    get_processed_csv_files_from_s3,
    get_s3_csv_files_with_timestamps,
    parse_bytes_to_dataframe,
    parse_file_to_dataframe,
    parse_zip_to_dataframe,
    unpivot_date_columns,
)
from sharkninja.apac_supply_chain.resources.utils_sharepoint import (
    download_sharepoint_file,
    get_sharepoint_files,
    get_sharepoint_files_recursive,
    get_sharepoint_folders,
    retry_on_transient_errors,
)
from sharkninja.common.constants import BUCKET
from sharkninja.common.share_point import Resource as SharePointResource
from sharkninja.common.snowflake import Client

load_dotenv()

BUCKET_NAME = BUCKET

__all__ = [
    "SharePointCATHelper",
    "StageParams",
    "FileFormatParams",
    "TableParams",
    "get_sharepoint_resource",
    "get_sharepoint_site",
    "get_cat_sharepoint_helper",
    "sanitize_name",
    "set_database_and_schema",
    "replace_excel_extension_with_csv",
    "get_logger",
    "create_stage",
    "get_latest_s3_file_name",
    "get_all_s3_file_names",
    "build_table_name",
    "rename_duplicate_columns",
    "log_current_db_info",
    "create_stage_in_snowflake",
    "create_file_formats",
    "create_table_from_all_file",
    "create_single_table_from_date_folder",
    "clean_dataframe",
    "generate_s3_path",
    "generate_s3_flat_path",
    "retry_on_transient_errors",
    "download_sharepoint_file",
    "get_sharepoint_files",
    "get_sharepoint_folders",
    "get_sharepoint_files_recursive",
    "create_table_from_all_file_with_columns",
    "parse_zip_to_dataframe",
    "parse_file_to_dataframe",
    "parse_bytes_to_dataframe",
    "unpivot_date_columns",
    "get_processed_csv_files_from_s3",
    "get_s3_csv_files_with_timestamps",
]


@dataclass(frozen=True)
class _SharePointFolderConfig:
    """Immutable folder settings for SharePoint category traversal."""

    site_name: str
    root_folder_name: str
    sub_folder: str


class SharePointCATHelper:
    """Helper class for accessing SharePoint CAT report folders."""

    def __init__(
        self,
        context: AssetExecutionContext,
        site_name: str,
        root_folder_name: str,
        sub_folder: str,
    ):
        """
        Initialize SharePoint CAT Helper.

        Args:
            context: Dagster execution context
            site_name: Name of the SharePoint site
            root_folder_name: Name of the root folder
            sub_folder: Name of the sub folder
        """
        self.context = context
        self._folder_config = _SharePointFolderConfig(
            site_name=site_name,
            root_folder_name=root_folder_name,
            sub_folder=sub_folder,
        )
        self.sharepoint = get_sharepoint_resource(context)
        self.site = get_sharepoint_site(
            context, self.sharepoint, self.site_name
        )
        self.root_folder = None
        self.root_sub_folder = None
        self.category_folders: List[Any] = []

    @property
    def site_name(self) -> str:
        """Return configured SharePoint site name."""
        return self._folder_config.site_name

    @property
    def root_folder_name(self) -> str:
        """Return configured SharePoint root folder name."""
        return self._folder_config.root_folder_name

    @property
    def sub_folder(self) -> str:
        """Return configured SharePoint sub folder path."""
        return self._folder_config.sub_folder

    @property
    def documents(self):
        """Return the SharePoint Documents list object."""
        return self.site.lists["Documents"]

    def load_root_folder(self):
        """Load the root folder from SharePoint."""
        root_folders = self.documents.drive.root.get_folders().execute_query()
        self.root_folder = next(
            (f for f in root_folders if f.name == self.root_folder_name), None
        )

        if not self.root_folder:
            raise ValueError(
                f"Root folder '{self.root_folder_name}' not found."
            )

        self.context.log.info("Root folder accessed successfully.")

    def load_sub_folder(self):
        """Load the sub folder from SharePoint."""
        if not self.root_folder:
            self.load_root_folder()

        self.root_sub_folder = (
            self.root_folder.get_by_path(self.sub_folder).get().execute_query()
        )

        self.context.log.info(
            f"Cost tracker folder accessed: {self.root_sub_folder}"
        )

    def list_category_folders(self):
        """List all category folders in the sub folder."""
        if not self.root_sub_folder:
            self.load_sub_folder()

        self.category_folders = (
            self.root_sub_folder.get_folders().execute_query()
        )

        self.context.log.info(
            f"Found {len(self.category_folders)} category folders."
        )
        folder_names = [folder.name for folder in self.category_folders]
        self.context.log.info(f"Folders List: {', '.join(folder_names)}")
        return self.category_folders


@dataclass
class StageParams:
    """Data class for Stage"""

    logger: Any
    s3_resource: Any
    connection: Any
    stage_name: str
    s3_path: str


@dataclass
class FileFormatParams:
    """Data class for File Format"""

    context: Any
    connection: Any
    parse_format: str
    skip_format: str


@dataclass(frozen=True)
class _TableFormatInfo:
    """Grouped file-format names used during Snowflake loads."""

    parse_format: str
    skip_format: str


@dataclass(frozen=True)
class _TableSourceInfo:
    """Grouped source path metadata for table load operations."""

    full_s3_path: str
    date_folder: str
    report_name: str


class TableParams:
    """Data class for Table"""

    _FIELD_ORDER = (
        "context",
        "connection",
        "category_name",
        "stage_name",
        "parse_format",
        "skip_format",
        "full_s3_path",
        "date_folder",
        "report_name",
    )

    def __init__(self, *args: Any, **kwargs: Any):
        data: Dict[str, Any] = {}
        if len(args) > len(self._FIELD_ORDER):
            raise TypeError("Too many positional arguments for TableParams")

        for index, value in enumerate(args):
            data[self._FIELD_ORDER[index]] = value

        for key, value in kwargs.items():
            if key not in self._FIELD_ORDER:
                raise TypeError(f"Unexpected argument for TableParams: {key}")
            if key in data:
                raise TypeError(
                    f"Multiple values for argument '{key}' in TableParams"
                )
            data[key] = value

        missing = [name for name in self._FIELD_ORDER if name not in data]
        if missing:
            raise TypeError(
                f"Missing required arguments for TableParams: {', '.join(missing)}"
            )

        self.context = data["context"]
        self.connection = data["connection"]
        self.category_name = data["category_name"]
        self.stage_name = data["stage_name"]

        self._format_info = _TableFormatInfo(
            parse_format=data["parse_format"],
            skip_format=data["skip_format"],
        )
        self._source_info = _TableSourceInfo(
            full_s3_path=data["full_s3_path"],
            date_folder=data["date_folder"],
            report_name=data["report_name"],
        )

    @property
    def parse_format(self) -> str:
        """Return parse file-format name."""
        return self._format_info.parse_format

    @property
    def skip_format(self) -> str:
        """Return skip-header file-format name."""
        return self._format_info.skip_format

    @property
    def full_s3_path(self) -> str:
        """Return S3 source prefix used for this table."""
        return self._source_info.full_s3_path

    @property
    def date_folder(self) -> str:
        """Return date folder component used in S3 paths."""
        return self._source_info.date_folder

    @property
    def report_name(self) -> str:
        """Return report identifier used by downstream naming logic."""
        return self._source_info.report_name


def get_sharepoint_resource(context):
    """
    Create and setup a SharePoint resource.

    Args:
        context: Dagster execution context

    Returns:
        SharePointResource: Configured SharePoint resource
    """
    sharepoint = SharePointResource(
        tenant_id=os.getenv("CAT_REPORT_TENANT_ID"),
        client_id=os.getenv("CAT_REPORT_CLIENT_ID"),
        client_secret=os.getenv("CAT_REPORT_CLIENT_SECRET"),
    )
    sharepoint.setup_for_execution(context)
    context.log.info("SharePoint resource created successfully - util.py")
    return sharepoint


def get_sharepoint_site(context, sharepoint, sharepoint_site_name: str):
    """
    Get SharePoint site by name.

    Args:
        context: Dagster execution context
        sharepoint: SharePoint resource
        sharepoint_site_name: Name of the SharePoint site

    Returns:
        SharePoint site object
    """
    context.log.info(sharepoint)
    api_url = f"{constants.SHAREPOINT_BASE_URL}{sharepoint_site_name}"
    context.log.info(f"Calling SharePoint API: {api_url}")
    sharepoint_client = getattr(sharepoint, "_client")

    return (
        sharepoint_client.sites.get_by_url(
            f"{constants.SHAREPOINT_BASE_URL}{sharepoint_site_name}"
        )
        .get()
        .execute_query()
    )


def get_cat_sharepoint_helper(
    context: AssetExecutionContext,
    site_name: str,
    root_folder_name: str,
    sub_folder: str,
) -> SharePointCATHelper:
    """
    Create and initialize a SharePoint CAT helper.

    Args:
        context: Dagster execution context
        site_name: Name of the SharePoint site
        root_folder_name: Name of the root folder
        sub_folder: Name of the sub folder

    Returns:
        SharePointCATHelper: Initialized helper instance
    """
    helper = SharePointCATHelper(
        context,
        site_name=site_name,
        root_folder_name=root_folder_name,
        sub_folder=sub_folder,
    )
    helper.load_root_folder()
    helper.load_sub_folder()
    helper.list_category_folders()
    return helper


def sanitize_name(name: str) -> str:
    """
    Sanitize a string to be a valid Snowflake identifier.

    - Replaces any sequence of non-alphanumeric characters with underscore
    - Collapses multiple underscores into one
    - Removes leading/trailing underscores

    Args:
        name: String to sanitize

    Returns:
        str: Sanitized string
    """
    name, ext = os.path.splitext(name.strip())  # keep extension
    sanitized = re.sub(r"[^A-Za-z0-9]+", "_", name)
    sanitized = re.sub(r"_+", "_", sanitized)
    sanitized = sanitized.strip("_")
    return f"{sanitized}{ext}"  # add original extension back


def set_database_and_schema(connection, logger, database, schema):
    """This function sets the current
    database and schema in Snowflake."""
    try:
        # Create a cursor
        cursor = connection.cursor()

        # Run SQL statements directly
        cursor.execute(f"USE DATABASE {database}")
        cursor.execute(f"USE SCHEMA {schema}")

        logger.info(f"Database set to: {database}")
        logger.info(f"Schema set to: {schema}")

        return connection
    except (DatabaseError, ProgrammingError) as e:
        logger.error(f"Error setting database and schema: {e}")
        raise
    finally:
        cursor.close()


def replace_excel_extension_with_csv(filename: str) -> str:
    """
    Replace .xlsx, .xlsm, or .xls extension with .csv in a filename.

    Args:
        filename: Original filename

    Returns:
        str: Filename with .csv extension
    """
    filename = filename.strip()
    return re.sub(
        r"\.(?:xlsm|xlsx|xls|xlsb)$", ".csv", filename, flags=re.IGNORECASE
    )


def get_logger(name="snowflake_asset"):
    """
    Get a logger instance.

    Args:
        name: Name of the logger (default: snowflake_asset)

    Returns:
        Logger instance
    """
    return logging.getLogger(name)


def create_stage(logger, s3_resource, connection, stage_name, s3_path):
    """
    Create a Snowflake stage for S3.

    Args:
        logger: Logger instance
        s3_resource: S3 resource object
        connection: Snowflake connection object
        stage_name: Name of the stage to create
        s3_path: S3 path for the stage
    """
    data_set_def = None
    dir_ = s3_path
    client = Client(logger, s3_resource, data_set_def, connection)

    logger.info(
        f"Snowflake client created: S3 Resource = {s3_resource}, "
        f"Connection = {connection}"
    )
    logger.info(f"Creating stage with S3 path and stage_name: {dir_}")
    client.create_stage(s3_resource, dir_, stage_name)
    logger.info("Stage created successfully with stage_name and s3_path.")


def get_latest_s3_file_name(
    context, prefix: str, s3_resource: S3Resource
) -> Optional[str]:
    """
    Return the key (file name) of the latest modified file under S3 prefix.

    Args:
        context: Dagster execution context
        prefix: S3 prefix (folder path)

    Returns:
        Optional[str]: Name of the latest file or None if no files found
    """
    s3_client = s3_resource.get_client()

    context.log.info(
        f"Checking S3 path to get latest file based on timestamp: "
        f"s3://{BUCKET_NAME}/{prefix}"
    )

    response = s3_client.list_objects_v2(Bucket=BUCKET_NAME, Prefix=prefix)

    if "Contents" not in response or not response["Contents"]:
        context.log.info(
            f"⚠️ No files found under prefix '{prefix}' in bucket "
            f"'{BUCKET_NAME}'."
        )
        return None

    # Sort files by LastModified timestamp descending
    latest_file = max(response["Contents"], key=lambda x: x["LastModified"])

    context.log.info(
        f"📄 Latest file: {latest_file['Key']} "
        f"(Last modified: {latest_file['LastModified']})"
    )

    full_key = latest_file["Key"]
    file_name = os.path.basename(full_key)

    context.log.info(
        f"📄 Latest file name: {file_name} "
        f"(Last modified: {latest_file['LastModified']})"
    )

    return file_name


def get_all_s3_file_names(
    context, prefix: str, s3_resource: S3Resource
) -> List[str]:
    """
    Return a list of all file names under the given S3 prefix.

    Args:
        context: Dagster execution context
        prefix: S3 prefix (folder path)

    Returns:
        List[str]: List of file names under the prefix
    """
    s3_client = s3_resource.get_client()

    context.log.info(f"🔍 Scanning S3 path: s3://{BUCKET_NAME}/{prefix}")

    response = s3_client.list_objects_v2(Bucket=BUCKET_NAME, Prefix=prefix)

    if "Contents" not in response or not response["Contents"]:
        context.log.info(
            f"⚠️ No files found under prefix '{prefix}' in bucket "
            f"'{BUCKET_NAME}'."
        )
        return []

    file_names = [
        os.path.basename(obj["Key"])
        for obj in response["Contents"]
        if obj["Key"].endswith(".csv")
    ]

    context.log.info(
        f"📁 Found {len(file_names)} files under '{prefix}': {file_names}"
    )

    return file_names


def build_table_name(category_name: str, file_name: str) -> str:
    """
    Build a table name from category and file name.

    Args:
        category_name: Name of the category
        file_name: Name of the file

    Returns:
        str: Constructed table name
    """
    category_clean = re.sub(r"[^a-zA-Z0-9]+", "_", category_name).upper()
    base_name = file_name.rsplit(".", 1)[0]

    if "_action_log_" in base_name.lower():
        suffix_part = base_name.lower().split("_action_log_")[-1]
    elif "action log " in base_name.lower():
        suffix_part = base_name.lower().split("action log ")[-1]
    else:
        suffix_part = base_name

    suffix_clean = (
        re.sub(r"[^a-zA-Z0-9]+", "_", suffix_part).upper().strip("_")
    )

    return f"{category_clean}_{suffix_clean}"


def rename_duplicate_columns(
    df: pd.DataFrame, prefix: str = "updated"
) -> pd.DataFrame:
    """
    Rename duplicate columns by appending an incremental suffix.

    Example:
        ['id', 'name', 'name'] -> ['id', 'name', 'name_1']

    Args:
        df: Input DataFrame
        prefix: Prefix for renamed columns (default: updated)

    Returns:
        pd.DataFrame: DataFrame with renamed columns
    """
    seen: Dict[str, int] = {}
    new_cols: list[str] = []

    for col in df.columns:
        col_clean = col.strip()
        if col_clean in seen:
            seen[col_clean] += 1
            new_cols.append(f"{prefix}{col_clean}_{seen[col_clean]}")
        else:
            seen[col_clean] = 0
            new_cols.append(col_clean)

    df.columns = new_cols
    return df


def log_current_db_info(connection, context):
    """Log current Snowflake session details."""
    cursor = connection.cursor()
    cursor.execute(
        (
            "SELECT CURRENT_DATABASE(), "
            "CURRENT_SCHEMA(), "
            "CURRENT_ROLE(), "
            "CURRENT_WAREHOUSE(), "
            "CURRENT_USER()"
        )
    )
    db_info = cursor.fetchall()
    context.log.info(
        f"Current database, schema, role, warehouse, user: {db_info}"
    )


def create_stage_in_snowflake(params: StageParams):
    """Create Snowflake stage for S3 data."""
    create_stage(
        params.logger,
        params.s3_resource,
        params.connection,
        params.stage_name,
        params.s3_path,
    )


def create_file_formats(params: FileFormatParams):
    """Create Snowflake file formats for parsing and skipping headers."""
    create_file_format(
        params.context,
        params.connection,
        params.parse_format,
        parse_header=True,
        skip_header=None,
    )
    create_file_format(
        params.context,
        params.connection,
        params.skip_format,
        parse_header=False,
        skip_header=1,
    )


def create_table_from_all_file(params: TableParams, s3_resource: S3Resource):
    """Create Snowflake table using all S3 files."""
    s3_latest_all_files = get_all_s3_file_names(
        params.context, params.full_s3_path, s3_resource
    )

    # If only one file, use category_name as table name
    if (
        params.report_name
        in (
            "CBOM",
            "SUPPLIER_MAPPING",
            "FPO_HISTORY",
            "PROJECT_TRACKER",
            "SUB_CATEGORY",
        )
        or len(s3_latest_all_files) == 1
    ):
        table_name = params.category_name
        s3_file = s3_latest_all_files[0]
        full_stage_path = (
            f"@{params.stage_name}/"
            f"{params.category_name}/"
            f"{params.date_folder}/"
            f"{s3_file}"
        )
        create_table_using_infer_schema_parse_columns(
            params.context,
            params.connection,
            table_name,
            full_stage_path,
            params.parse_format,
        )
        for s3_file in s3_latest_all_files:
            full_stage_path = (
                f"@{params.stage_name}/"
                f"{params.category_name}/"
                f"{params.date_folder}/"
                f"{s3_file}"
            )
            copy_into_table(
                params.context,
                params.connection,
                table_name,
                full_stage_path,
                params.skip_format,
            )

    else:
        # Multiple files: use build_table_name logic
        for s3_file in s3_latest_all_files:
            table_name = build_table_name(params.category_name, s3_file)
            full_stage_path = (
                f"@{params.stage_name}/"
                f"{params.category_name}/"
                f"{params.date_folder}/"
                f"{s3_file}"
            )
            create_table_using_infer_schema_parse_columns(
                params.context,
                params.connection,
                table_name,
                full_stage_path,
                params.parse_format,
            )
            copy_into_table(
                params.context,
                params.connection,
                table_name,
                full_stage_path,
                params.skip_format,
            )


def _snowflake_table_exists(connection: Any, table_name: str) -> bool:
    """Return True if a table exists in the current Snowflake database/schema."""
    cursor = connection.cursor()
    try:
        safe_table = table_name.upper().replace("'", "''")
        cursor.execute(
            (
                "SELECT COUNT(*) "
                "FROM INFORMATION_SCHEMA.TABLES "
                "WHERE TABLE_CATALOG = CURRENT_DATABASE() "
                "AND TABLE_SCHEMA = CURRENT_SCHEMA() "
                f"AND TABLE_NAME = '{safe_table}'"
            )
        )
        return bool(cursor.fetchone()[0])
    finally:
        cursor.close()


def create_single_table_from_date_folder(
    params: TableParams,
    s3_resource: S3Resource,
    table_name: Optional[str] = None,
) -> dict[str, int]:
    """Create/load ONE Snowflake table from a flat S3 date folder.

    Expected S3 layout for the run:
        s3://<bucket>/<stage_base_prefix>/<date_folder>/<file>.csv

    Where the Snowflake stage is created with LOCATION pointing at:
        <stage_base_prefix>

    This function:
    1) Lists all CSV files under params.full_s3_path (which should include the date folder).
    2) Chooses the latest file (by LastModified) to infer schema.
    3) Creates/replaces a single target table.
    4) COPY INTO that table for every CSV file in the date folder.

    Returns:
        dict with counts: {"files_found": int, "files_loaded": int}
    """

    resolved_table_name = table_name or params.category_name
    files = get_all_s3_file_names(
        params.context, params.full_s3_path, s3_resource
    )
    if not files:
        params.context.log.warning(
            f"No CSV files found for load under S3 prefix: {params.full_s3_path}"
        )
        return {"files_found": 0, "files_loaded": 0}

    latest_file_name = get_latest_s3_file_name(
        params.context, params.full_s3_path, s3_resource
    )
    if not latest_file_name:
        params.context.log.warning(
            f"Unable to determine latest file under prefix: {params.full_s3_path}"
        )
        return {"files_found": len(files), "files_loaded": 0}

    date_folder = (
        params.date_folder
        or params.full_s3_path.rstrip("/").rsplit("/", 1)[-1]
    )

    latest_stage_path = (
        f"@{params.stage_name}/{date_folder}/{latest_file_name}"
    )

    # Always CREATE OR REPLACE table for hourly refresh (dbt snapshots capture changes)
    params.context.log.info(
        f"Creating/replacing table '{resolved_table_name}' using latest file: {latest_stage_path}"
    )
    create_table_using_infer_schema_parse_columns(
        params.context,
        params.connection,
        resolved_table_name,
        latest_stage_path,
        params.parse_format,
    )

    files_loaded = 0
    for file_name in files:
        full_stage_path = f"@{params.stage_name}/{date_folder}/{file_name}"
        copy_into_table(
            params.context,
            params.connection,
            resolved_table_name,
            full_stage_path,
            params.skip_format,
        )
        files_loaded += 1

    params.context.log.info(
        f"Loaded {files_loaded}/{len(files)} files into '{resolved_table_name}'."
    )
    return {"files_found": len(files), "files_loaded": files_loaded}


def clean_dataframe(
    full_df: pd.DataFrame,
    file_name: str,
) -> pd.DataFrame:
    """Clean and prepare the DataFrame for upload."""
    full_df.columns = full_df.columns.astype(str)
    cleaned_df = full_df.loc[:, ~full_df.columns.str.contains("^Unnamed")]
    cleaned_df.columns = (
        cleaned_df.columns.str.replace(
            r"[^A-Za-z0-9$%]+", "_", regex=True
        )  # Replace any character except A-Z, a-z, 0-9, $, % with _
        .str.replace(r"_+", "_", regex=True)  # Collapse multiple underscores
        .str.strip("_")  # Remove leading/trailing underscores
        .str.strip()  # Remove leading/trailing spaces
        .str.lower()  # Convert to lowercase
    )
    cleaned_df = rename_duplicate_columns(cleaned_df)
    cleaned_df["file_name"] = file_name
    cleaned_df["created_timestamp"] = datetime.datetime.utcnow().strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    return cleaned_df


def generate_s3_path(
    base_path: str, category_name: str, file_name: str, date_folder: str
) -> str:
    """Generate S3 path for the given category and file name."""
    sanitized_category_name = sanitize_name(category_name)
    sanitized_file_name = sanitize_name(file_name)
    final_file_name = replace_excel_extension_with_csv(sanitized_file_name)
    return f"{base_path}/{sanitized_category_name}/{date_folder}/{final_file_name}"


def generate_s3_flat_path(
    base_path: str, file_name: str, date_folder: str
) -> str:
    """Generate a flat S3 path (no category) for a given file name.

    Output layout:
        <base_path>/<date_folder>/<file>.csv
    """
    sanitized_file_name = sanitize_name(file_name)
    final_file_name = replace_excel_extension_with_csv(sanitized_file_name)
    return f"{base_path}/{date_folder}/{final_file_name}"


def create_table_from_all_file_with_columns(
    params: TableParams, s3_resource: S3Resource, column_list: list
):
    """Create Snowflake table using predefined columns and copy files (optionally latest only).

    Args:
        params: TableParams with connection and stage info
        s3_resource: S3 resource to list files
        column_list: List of column names from constants
    """
    # Get all CSV files from S3 (scans all month subfolders)
    s3_latest_all_files = get_all_s3_file_names(
        params.context, params.full_s3_path, s3_resource
    )

    params.context.log.info(
        f"Found {len(s3_latest_all_files)} total files in S3 path: {params.full_s3_path}"
    )

    # Filter to latest file only if configured
    if constants.FPO_DAILY_PROCESS_LATEST_ONLY:
        if s3_latest_all_files:
            # Sort files to get the latest one (by path which includes month folder)
            sorted_files = sorted(s3_latest_all_files, reverse=True)
            latest_file = sorted_files[0]
            s3_latest_all_files = [latest_file]
            params.context.log.info(
                f"Processing LATEST file only: {latest_file}"
            )
        else:
            params.context.log.warning(
                "No files found in S3. Skipping table creation."
            )
            return

    if not s3_latest_all_files:
        params.context.log.warning(
            "No files found after filtering. Skipping table creation."
        )
        return

    table_name = params.category_name

    # Create table using predefined columns from constants
    params.context.log.info(
        f"Creating table '{table_name}' with {len(column_list)} predefined columns"
    )
    create_table_with_columns(
        params.context,
        params.connection,
        table_name,
        column_list,
    )

    # Copy data from filtered CSV files into the table
    params.context.log.info(
        f"Copying data from {len(s3_latest_all_files)} files into '{table_name}'"
    )

    for idx, s3_file in enumerate(s3_latest_all_files, 1):
        full_stage_path = (
            f"@{params.stage_name}/" f"{params.full_s3_path}/" f"{s3_file}"
        )

        params.context.log.info(
            f"Copying file {idx}/{len(s3_latest_all_files)}: {s3_file}"
        )

        copy_into_table(
            params.context,
            params.connection,
            table_name,
            full_stage_path,
            params.skip_format,
        )

    params.context.log.info(
        f"Successfully loaded {len(s3_latest_all_files)} files into '{table_name}'"
    )
