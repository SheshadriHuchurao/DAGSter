"""FPO Daily assets for SharePoint to S3 to Snowflake migration."""

import io
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import PurePosixPath
from threading import Lock
from typing import Any, List, Set, Tuple

import pandas as pd
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource
from dotenv import load_dotenv

from dagster import AssetExecutionContext, asset
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
    FPO_DAILY_EXPECTED_COLUMNS,
    FPO_DAILY_FILE_SUB_FOLDER,
    FPO_DAILY_PROCESS_LATEST_ONLY,
    FPO_DAILY_S3_BASE_PATH,
    FPO_DAILY_SHEET_NAME,
    FPO_DAILY_STAGE_NAME,
    FPO_DAILY_TABLE_NAME,
    FPO_SHAREPOINT_ROOT_FOLDER,
    FPO_SHAREPOINT_ROOT_SUB_FOLDER,
    FPO_SHAREPOINT_SITE_NAME,
    PARSE_HEADER_FILE_FORMAT,
    SKIP_HEADER_FILE_FORMAT,
)
from sharkninja.apac_supply_chain.resources.etl import (
    create_table_with_columns,
)
from sharkninja.apac_supply_chain.resources.utils import (
    FileFormatParams,
    StageParams,
    clean_dataframe,
    create_file_formats,
    create_stage_in_snowflake,
    download_sharepoint_file,
    get_sharepoint_resource,
    get_sharepoint_site,
    sanitize_name,
    set_database_and_schema,
)
from sharkninja.common.constants import BUCKET
from sharkninja.common.division import FileDef
from sharkninja.common.utils import upload_to_s3

# Thread-safe tracking
PROCESSED_FILES_TRACKER: Set[str] = set()
PROCESSED_FILES_LOCK = Lock()
FILES_IN_PROGRESS: Set[str] = set()
FILES_IN_PROGRESS_LOCK = Lock()
SHAREPOINT_DOWNLOAD_LOCK = Lock()


class FpoDailyFileDef(FileDef):  # pylint: disable=too-few-public-methods
    """File definition for FPO daily files."""

    def __init__(self, path: PurePosixPath) -> None:
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "extension", "csv")


def _extract_month_from_filename(file_name: str) -> str:
    """Extract YYYY-MM from filename."""
    match = re.search(r"(\d{4})[-_]?(\d{2})[-_]?(\d{2})", file_name)
    return f"{match.group(1)}-{match.group(2)}" if match else "unknown"


def _standardize_dataframe_columns(
    df: pd.DataFrame, context: AssetExecutionContext
) -> pd.DataFrame:
    """Standardize DataFrame to match expected columns."""
    missing = set(FPO_DAILY_EXPECTED_COLUMNS) - set(df.columns)
    if missing:
        context.log.info(f"FPO Daily | Adding {len(missing)} missing columns")

    standardized_df = pd.DataFrame()
    for col in FPO_DAILY_EXPECTED_COLUMNS:
        standardized_df[col] = df[col] if col in df.columns else None

    return standardized_df


def _get_processed_files_from_s3(  # pylint: disable=too-many-nested-blocks
    s3_resource: s3.S3Resource, context: AssetExecutionContext
) -> Set[str]:
    """Get already processed files from S3."""
    processed: Set[str] = set()
    s3_client = s3_resource.get_client()

    try:
        paginator = s3_client.get_paginator("list_objects_v2")
        pages = paginator.paginate(
            Bucket=BUCKET, Prefix=f"{FPO_DAILY_S3_BASE_PATH}/"
        )

        for page in pages:
            if "Contents" in page:
                for obj in page["Contents"]:
                    key = obj["Key"]
                    if key.endswith(".csv"):
                        filename = key.split("/")[-1]
                        # Skip unsanitized files
                        if not any(
                            c in filename
                            for c in ["+", " ", "(", ")", "[", "]", "&", "#"]
                        ):
                            processed.add(filename)

        context.log.info(
            f"FPO Daily | Found {len(processed)} processed files in S3"
        )
    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.warning(f"FPO Daily | Error scanning S3: {exc}")

    return processed


def _mark_file_as_processed(file_name: str) -> None:
    """Mark file as processed in tracker."""
    with PROCESSED_FILES_LOCK:
        PROCESSED_FILES_TRACKER.add(file_name)


def _get_sharepoint_daily_folder(context: AssetExecutionContext) -> Any:
    """Access SharePoint Daily FPO folder."""
    sharepoint = get_sharepoint_resource(context)
    site = get_sharepoint_site(context, sharepoint, FPO_SHAREPOINT_SITE_NAME)
    documents = site.lists["Documents"]

    root_folders = documents.drive.root.get_folders().execute_query()
    root_folder = next(
        (f for f in root_folders if f.name == FPO_SHAREPOINT_ROOT_FOLDER), None
    )
    if not root_folder:
        raise ValueError(f"Folder '{FPO_SHAREPOINT_ROOT_FOLDER}' not found")

    power_bi_folder = (
        root_folder.get_by_path(FPO_SHAREPOINT_ROOT_SUB_FOLDER)
        .get()
        .execute_query()
    )
    daily_folder = (
        power_bi_folder.get_by_path(FPO_DAILY_FILE_SUB_FOLDER)
        .get()
        .execute_query()
    )

    return daily_folder


def _get_files_from_daily_folder(
    context: AssetExecutionContext, daily_folder: Any
) -> List[Any]:
    """Get files from SharePoint, optionally filter to latest."""
    files = daily_folder.get_files().execute_query()
    context.log.info(f"FPO Daily | Found {len(files)} files")

    if FPO_DAILY_PROCESS_LATEST_ONLY and files:
        files = [sorted(files, key=lambda f: f.name, reverse=True)[0]]
        context.log.info("FPO Daily | Processing latest file only")

    return files


def _filter_unprocessed_files(
    files: List[Any], processed: Set[str], context: AssetExecutionContext
) -> Tuple[List[Any], int]:
    """Filter to get only unprocessed files."""
    unprocessed: List[Any] = []
    skipped = 0

    for file in files:
        sanitized = sanitize_name(file.name)
        csv_name = sanitized.rsplit(".", 1)[0] + ".csv"

        if csv_name not in processed:
            unprocessed.append(file)
        else:
            skipped += 1

    context.log.info(
        f"FPO Daily | {len(unprocessed)} new, {skipped} already processed"
    )
    return unprocessed, skipped


def _read_excel_to_dataframe(
    file: Any, context: AssetExecutionContext
) -> Tuple[bool, pd.DataFrame, int]:
    """Download and read Excel file from SharePoint."""
    max_retries = 3
    retry_delay = 2

    for attempt in range(max_retries):
        try:
            with SHAREPOINT_DOWNLOAD_LOCK:
                file_stream = download_sharepoint_file(file)

            time.sleep(0.1)

            if file_stream is None:
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                    continue
                return False, pd.DataFrame(), 0

            file_stream.seek(0)

            engine = (
                "pyxlsb" if file.name.lower().endswith(".xlsb") else "openpyxl"
            )
            df = pd.read_excel(
                file_stream, sheet_name=FPO_DAILY_SHEET_NAME, engine=engine
            )

            row_count = len(df)
            if df.empty:
                context.log.warning(f"FPO Daily | File {file.name} is empty")
                return False, pd.DataFrame(), 0

            return True, df, row_count

        except Exception as exc:  # pylint: disable=broad-exception-caught
            if attempt < max_retries - 1:
                time.sleep(retry_delay)
                continue
            context.log.error(f"FPO Daily | Error reading {file.name}: {exc}")
            return False, pd.DataFrame(), 0

    return False, pd.DataFrame(), 0


def _build_s3_path_with_month(file_name: str, month_year: str) -> str:
    """Build S3 path with month partitioning."""
    sanitized = sanitize_name(file_name)
    csv_name = sanitized.rsplit(".", 1)[0] + ".csv"
    return f"{FPO_DAILY_S3_BASE_PATH}/{month_year}/{csv_name}"


def _upload_csv_to_s3(
    s3_resource: s3.S3Resource,
    s3_path: str,
    csv_bytes: io.BytesIO,
    context: AssetExecutionContext,
) -> bool:
    """Upload CSV to S3."""
    try:
        file_def = FpoDailyFileDef(PurePosixPath(s3_path))
        upload_to_s3(s3_resource, file_def, file_like_object=csv_bytes)
        context.log.info(f"FPO Daily | ✓ Uploaded to s3://{BUCKET}/{s3_path}")
        return True
    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.error(f"FPO Daily | Upload error: {exc}")
        return False


def _process_single_file(
    file: Any, s3_resource: s3.S3Resource, context: AssetExecutionContext
) -> bool:
    """Process single file: SharePoint → transform → S3."""
    # Validate extension
    if not file.name.lower().endswith((".xlsx", ".xls", ".xlsm", ".xlsb")):
        return False

    # Claim file
    with FILES_IN_PROGRESS_LOCK:
        if (
            file.name in FILES_IN_PROGRESS
            or file.name in PROCESSED_FILES_TRACKER
        ):
            return False
        FILES_IN_PROGRESS.add(file.name)

    try:
        # Read Excel
        success, df, row_count = _read_excel_to_dataframe(file, context)
        if not success:
            return False

        # Transform
        df = clean_dataframe(df, file.name)
        df = _standardize_dataframe_columns(df, context)

        if df.empty:
            return False

        # Build S3 path
        month_year = _extract_month_from_filename(file.name)
        s3_path = _build_s3_path_with_month(file.name, month_year)
        final_filename = s3_path.split("/")[-1]

        # Add metadata
        df["file_name"] = final_filename

        # Upload
        csv_bytes = io.BytesIO(df.to_csv(index=False).encode())
        upload_success = _upload_csv_to_s3(
            s3_resource, s3_path, csv_bytes, context
        )

        if upload_success:
            _mark_file_as_processed(file.name)
            context.log.info(f"FPO Daily | ✓ {file.name} ({row_count} rows)")

        return upload_success

    finally:
        with FILES_IN_PROGRESS_LOCK:
            FILES_IN_PROGRESS.discard(file.name)


def _process_all_files(
    files: List[Any],
    s3_resource: s3.S3Resource,
    context: AssetExecutionContext,
) -> Tuple[int, int]:
    """Process all files in parallel."""
    processed_count = 0
    failed_count = 0
    counts_lock = Lock()

    max_workers = min(10, len(files)) if len(files) > 1 else 1
    context.log.info(
        f"FPO Daily | Processing {len(files)} files with {max_workers} workers"
    )

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_to_file = {
            executor.submit(_process_single_file, f, s3_resource, context): f
            for f in files
        }

        for future in as_completed(future_to_file):
            file = future_to_file[future]
            try:
                if future.result():
                    with counts_lock:
                        processed_count += 1
                else:
                    with counts_lock:
                        failed_count += 1
            except Exception as exc:  # pylint: disable=broad-exception-caught
                with counts_lock:
                    failed_count += 1
                context.log.error(f"FPO Daily | Error: {file.name}: {exc}")

    return processed_count, failed_count


@asset
def fpo_daily_sharepoint_to_s3(
    context: AssetExecutionContext, s3_resource: s3.S3Resource
) -> None:
    """Extract FPO daily data from SharePoint and upload to S3."""
    load_dotenv()

    context.log.info("FPO Daily | Starting SharePoint to S3")

    try:
        processed_files = _get_processed_files_from_s3(s3_resource, context)
        daily_folder = _get_sharepoint_daily_folder(context)
        all_files = _get_files_from_daily_folder(context, daily_folder)
        unprocessed_files, already_processed = _filter_unprocessed_files(
            all_files, processed_files, context
        )

        # Log processed files
        if processed_files:
            context.log.info(
                f"FPO Daily | Already Processed Files ({len(processed_files)}): "
                f"{sorted(list(processed_files))[:10]}{'...' if len(processed_files) > 10 else ''}"
            )
        else:
            context.log.info("FPO Daily | No previously processed files found")

        # Log unprocessed files
        if unprocessed_files:
            unprocessed_names = [f.name for f in unprocessed_files]
            context.log.info(
                f"FPO Daily | Unprocessed Files ({len(unprocessed_names)}): "
                f"{unprocessed_names[:10]}{'...' if len(unprocessed_names) > 10 else ''}"
            )
        else:
            context.log.info("FPO Daily | No new files to process")
            return

        processed_count, failed_count = _process_all_files(
            unprocessed_files, s3_resource, context
        )

        context.log.info(
            f"FPO Daily | Summary: {len(all_files)} total, "
            f"{already_processed} skipped, "
            f"{processed_count} success, {failed_count} failed"
        )

    except Exception as exc:
        context.log.error(f"FPO Daily | Error: {exc}", exc_info=True)
        raise


def _get_all_s3_files(
    s3_resource: s3.S3Resource, context: AssetExecutionContext
) -> List[Tuple[str, Any]]:
    """Get all S3 files with paths and timestamps."""
    s3_client = s3_resource.get_client()
    response = s3_client.list_objects_v2(
        Bucket=BUCKET, Prefix=FPO_DAILY_S3_BASE_PATH
    )

    if "Contents" not in response:
        return []

    file_data = []
    for obj in response["Contents"]:
        if obj["Key"].endswith(".csv"):
            full_key = obj["Key"]
            relative_path = full_key[len(FPO_DAILY_S3_BASE_PATH) :].lstrip("/")
            last_modified = obj["LastModified"]
            filename = relative_path.split("/")[-1]

            # Skip unsanitized files
            if not any(
                c in filename for c in ["+", " ", "(", ")", "[", "]", "&", "#"]
            ):
                file_data.append((relative_path, last_modified))

    context.log.info(f"FPO Daily | Found {len(file_data)} CSV files in S3")
    return file_data


def _copy_into_table_with_filename(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    context: AssetExecutionContext,
    connection: Any,
    table_name: str,
    stage_path: str,
    file_format: str,
    file_name_value: str,
) -> None:
    """Copy data into Snowflake with file_name tracking."""
    cursor = connection.cursor()

    data_columns = [
        col
        for col in FPO_DAILY_EXPECTED_COLUMNS
        if col not in ["file_name", "created_timestamp"]
    ]

    column_list = ", ".join(
        [
            f'"{col}"'
            for col in data_columns + ["file_name", "created_timestamp"]
        ]
    )
    dollar_columns = ", ".join([f"${i+1}" for i in range(len(data_columns))])

    copy_sql = f"""
        COPY INTO {table_name.upper()} ({column_list})
        FROM (
            SELECT {dollar_columns}, '{file_name_value}', CURRENT_TIMESTAMP()
            FROM '{stage_path}'
        )
        FILE_FORMAT = (FORMAT_NAME = '{file_format}');
    """

    # Log SQL statement
    context.log.info(
        f"FPO Daily | Executing COPY INTO for file: {file_name_value}"
    )
    context.log.info(f"FPO Daily | SQL Statement: {copy_sql.strip()}")

    cursor.execute(copy_sql)
    result = cursor.fetchall()

    # Log Snowflake response
    context.log.info(f"FPO Daily | Snowflake Response: {result}")

    if result and len(result[0]) > 1:
        context.log.info(
            f"FPO Daily | ✓ Loaded {result[0][1]} rows from {file_name_value}"
        )

    cursor.close()


def _get_loaded_files_from_snowflake(
    context: AssetExecutionContext, connection: Any
) -> Set[str]:
    """Get files already loaded into Snowflake."""
    cursor = connection.cursor()

    try:
        cursor.execute(
            f"DESCRIBE TABLE {APAC_SNOWFLAKE_DATABASE}."
            f"{APAC_SNOWFLAKE_SCHEMA}.{FPO_DAILY_TABLE_NAME}"
        )
        columns_info = cursor.fetchall()
        existing_columns = {row[0].lower() for row in columns_info}

        if "file_name" not in existing_columns:
            context.log.error("FPO Daily | Table missing 'file_name' column!")
            cursor.close()
            return set()

        cursor.execute(
            f'SELECT DISTINCT "file_name" '
            f"FROM {APAC_SNOWFLAKE_DATABASE}.{APAC_SNOWFLAKE_SCHEMA}."
            f'{FPO_DAILY_TABLE_NAME} WHERE "file_name" IS NOT NULL'
        )

        loaded_files = {row[0] for row in cursor.fetchall() if row[0]}
        context.log.info(
            f"FPO Daily | Found {len(loaded_files)} loaded files in Snowflake"
        )
        cursor.close()
        return loaded_files

    except Exception:  # pylint: disable=broad-exception-caught
        context.log.info("FPO Daily | Table does not exist yet")
        cursor.close()
        return set()


def _setup_snowflake_objects(
    stage_params: StageParams,
    file_format_params: FileFormatParams,
    context: AssetExecutionContext,
) -> bool:
    """Create Snowflake stage and file formats."""
    try:
        create_stage_in_snowflake(stage_params)
        create_file_formats(file_format_params)
        return True
    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.error(f"FPO Daily | Setup error: {exc}", exc_info=True)
        return False


def _load_data_to_table(
    context: AssetExecutionContext,
    connection: Any,
    s3_resource: s3.S3Resource,
) -> bool:
    """Load all data from S3 into Snowflake table."""
    try:
        # Get S3 files
        s3_file_data = _get_all_s3_files(s3_resource, context)
        if not s3_file_data:
            context.log.info("FPO Daily | No files in S3")
            return False

        # Get loaded files
        loaded_files = _get_loaded_files_from_snowflake(context, connection)

        # Log already loaded files
        if loaded_files:
            context.log.info(
                f"FPO Daily | Already Loaded Files ({len(loaded_files)}): "
                f"{sorted(list(loaded_files))[:10]}{'...' if len(loaded_files) > 10 else ''}"
            )
        else:
            context.log.info("FPO Daily | No previously loaded files found")

        # Filter unloaded
        unloaded = [
            (path, mod)
            for path, mod in s3_file_data
            if path.split("/")[-1] not in loaded_files
        ]

        # Log unloaded files
        if unloaded:
            unloaded_names = [path.split("/")[-1] for path, _ in unloaded]
            context.log.info(
                f"FPO Daily | Unloaded Files ({len(unloaded_names)}): "
                f"{unloaded_names[:10]}{'...' if len(unloaded_names) > 10 else ''}"
            )

        context.log.info(
            f"FPO Daily | {len(unloaded)} new, {len(loaded_files)} loaded"
        )

        # Filter to latest if configured
        if FPO_DAILY_PROCESS_LATEST_ONLY and unloaded:
            unloaded = [sorted(unloaded, key=lambda x: x[1], reverse=True)[0]]

        if not unloaded:
            context.log.info("FPO Daily | No new files to load")
            return True

        # Create table
        context.log.info(
            f"FPO Daily | Creating/Verifying table: {FPO_DAILY_TABLE_NAME}"
        )
        context.log.info(
            f"FPO Daily | Table columns ({len(FPO_DAILY_EXPECTED_COLUMNS)}): "
            f"{FPO_DAILY_EXPECTED_COLUMNS[:5]}..."
        )
        create_table_with_columns(
            context,
            connection,
            FPO_DAILY_TABLE_NAME,
            FPO_DAILY_EXPECTED_COLUMNS,
        )
        context.log.info(f"FPO Daily | ✓ Table {FPO_DAILY_TABLE_NAME} ready")

        # Load files
        for idx, (s3_file_path, _) in enumerate(unloaded, 1):
            filename = s3_file_path.split("/")[-1]
            stage_path = f"@{FPO_DAILY_STAGE_NAME}/{s3_file_path}"

            context.log.info(
                f"FPO Daily | [{idx}/{len(unloaded)}] Loading {filename}"
            )

            _copy_into_table_with_filename(
                context,
                connection,
                FPO_DAILY_TABLE_NAME,
                stage_path,
                SKIP_HEADER_FILE_FORMAT,
                filename,
            )

        context.log.info(f"FPO Daily | ✓ Loaded {len(unloaded)} files")
        return True

    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.error(f"FPO Daily | Load error: {exc}", exc_info=True)
        return False


@asset(deps=["fpo_daily_sharepoint_to_s3"])
def fpo_daily_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """Load FPO daily data from S3 to Snowflake."""
    load_dotenv()

    context.log.info("FPO Daily | Starting S3 to Snowflake")

    with snowflake.get_connection() as connection:
        set_database_and_schema(
            connection,
            context.log,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )

        # Setup stage and formats
        stage_params = StageParams(
            logger=context.log,
            s3_resource=s3_resource,
            connection=connection,
            stage_name=FPO_DAILY_STAGE_NAME,
            s3_path=FPO_DAILY_S3_BASE_PATH,
        )

        # pylint: disable=duplicate-code
        file_format_params = FileFormatParams(
            context=context,
            connection=connection,
            parse_format=PARSE_HEADER_FILE_FORMAT,
            skip_format=SKIP_HEADER_FILE_FORMAT,
        )
        # pylint: enable=duplicate-code

        if not _setup_snowflake_objects(
            stage_params, file_format_params, context
        ):
            raise RuntimeError("Failed to setup Snowflake objects")

        # Load data
        if not _load_data_to_table(context, connection, s3_resource):
            raise RuntimeError("Failed to load data")

        context.log.info("FPO Daily | ✓ S3 to Snowflake complete")
