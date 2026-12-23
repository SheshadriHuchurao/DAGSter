"""FPO Weekly assets for SharePoint to S3 to Snowflake migration."""

import io
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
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
    FPO_SHAREPOINT_ROOT_FOLDER,
    FPO_SHAREPOINT_ROOT_SUB_FOLDER,
    FPO_SHAREPOINT_SITE_NAME,
    FPO_WEEKLY_EXPECTED_COLUMNS,
    FPO_WEEKLY_FILE_SUB_FOLDER,
    FPO_WEEKLY_S3_BASE_PATH,
    FPO_WEEKLY_SHEET_NAME,
    FPO_WEEKLY_STAGE_NAME,
    FPO_WEEKLY_TABLE_NAME,
    PARSE_HEADER_FILE_FORMAT,
    SKIP_HEADER_FILE_FORMAT,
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

# Weekly thread-safe tracking
FILES_IN_PROGRESS_WEEKLY: Set[str] = set()
FILES_IN_PROGRESS_LOCK_WEEKLY = Lock()
SHAREPOINT_DOWNLOAD_LOCK_WEEKLY = Lock()


class FpoWeeklyFileDef(FileDef):  # pylint: disable=too-few-public-methods
    """File definition for FPO weekly files."""

    def __init__(self, path: PurePosixPath) -> None:
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "extension", "csv")


def _extract_month_from_filename_weekly(file_name: str) -> str:
    """Extract YYYY-MM from filename."""
    match = re.search(r"(\d{4})[-_]?(\d{2})[-_]?(\d{2})", file_name)
    return f"{match.group(1)}-{match.group(2)}" if match else "unknown"


def _get_current_date_folder_weekly() -> str:
    """Get current date folder for this weekly run (YYYY-MM-DD)."""
    return datetime.now().strftime("%Y-%m-%d")


def _standardize_dataframe_columns_weekly(
    dataframe_weekly: pd.DataFrame,
    context: AssetExecutionContext,
) -> pd.DataFrame:
    """Standardize DataFrame to match expected columns."""
    missing_columns_weekly = set(FPO_WEEKLY_EXPECTED_COLUMNS) - set(
        dataframe_weekly.columns
    )
    if missing_columns_weekly:
        context.log.info(
            f"FPO Weekly | Adding {len(missing_columns_weekly)} missing columns"
        )

    standardized_dataframe_weekly = pd.DataFrame()
    for column_weekly in FPO_WEEKLY_EXPECTED_COLUMNS:
        standardized_dataframe_weekly[column_weekly] = (
            dataframe_weekly[column_weekly]
            if column_weekly in dataframe_weekly.columns
            else None
        )

    return standardized_dataframe_weekly


def _build_s3_relative_path_with_month_and_date_weekly(
    file_name: str,
    month_year_weekly: str,
    date_folder_weekly: str,
) -> str:
    """Build relative S3 path with month and date partitioning."""
    sanitized_weekly = sanitize_name(file_name)
    csv_name_weekly = sanitized_weekly.rsplit(".", 1)[0] + ".csv"
    return f"{month_year_weekly}/{date_folder_weekly}/{csv_name_weekly}"


def _build_s3_path_with_month_and_date_weekly(
    file_name: str,
    month_year_weekly: str,
    date_folder_weekly: str,
) -> str:
    """Build full S3 path with month and date partitioning."""
    relative_path_weekly = _build_s3_relative_path_with_month_and_date_weekly(
        file_name,
        month_year_weekly,
        date_folder_weekly,
    )
    return f"{FPO_WEEKLY_S3_BASE_PATH}/{relative_path_weekly}"


def _get_sharepoint_weekly_folder(context: AssetExecutionContext) -> Any:
    """Access SharePoint folder for weekly run."""
    sharepoint_weekly = get_sharepoint_resource(context)
    site_weekly = get_sharepoint_site(
        context,
        sharepoint_weekly,
        FPO_SHAREPOINT_SITE_NAME,
    )
    documents_weekly = site_weekly.lists["Documents"]

    root_folders_weekly = (
        documents_weekly.drive.root.get_folders().execute_query()
    )
    root_folder_weekly = next(
        (
            folder_weekly
            for folder_weekly in root_folders_weekly
            if folder_weekly.name == FPO_SHAREPOINT_ROOT_FOLDER
        ),
        None,
    )
    if not root_folder_weekly:
        raise ValueError(f"Folder '{FPO_SHAREPOINT_ROOT_FOLDER}' not found")

    power_bi_folder_weekly = (
        root_folder_weekly.get_by_path(FPO_SHAREPOINT_ROOT_SUB_FOLDER)
        .get()
        .execute_query()
    )
    weekly_folder = (
        power_bi_folder_weekly.get_by_path(FPO_WEEKLY_FILE_SUB_FOLDER)
        .get()
        .execute_query()
    )

    return weekly_folder


def _get_files_from_weekly_folder(
    context: AssetExecutionContext,
    weekly_folder: Any,
) -> List[Any]:
    """Get all files from SharePoint weekly folder."""
    files_weekly = weekly_folder.get_files().execute_query()
    context.log.info(f"FPO Weekly | Found {len(files_weekly)} files")
    return files_weekly


def _read_excel_to_dataframe_weekly(
    file_weekly: Any,
    context: AssetExecutionContext,
) -> Tuple[bool, pd.DataFrame, int]:
    """Download and read weekly Excel file from SharePoint."""
    max_retries_weekly = 3
    retry_delay_weekly = 2

    for attempt_weekly in range(max_retries_weekly):
        try:
            with SHAREPOINT_DOWNLOAD_LOCK_WEEKLY:
                file_stream_weekly: Any = download_sharepoint_file(file_weekly)

            time.sleep(0.1)

            if file_stream_weekly is None:
                if attempt_weekly < max_retries_weekly - 1:
                    time.sleep(retry_delay_weekly)
                    continue
                return False, pd.DataFrame(), 0

            file_stream_weekly.seek(0)

            engine_weekly = (
                "pyxlsb"
                if file_weekly.name.lower().endswith(".xlsb")
                else "openpyxl"
            )
            dataframe_weekly = pd.read_excel(
                file_stream_weekly,
                sheet_name=FPO_WEEKLY_SHEET_NAME,
                engine=engine_weekly,
            )

            row_count_weekly = len(dataframe_weekly)
            if dataframe_weekly.empty:
                context.log.warning(
                    f"FPO Weekly | File {file_weekly.name} is empty"
                )
                return False, pd.DataFrame(), 0

            return True, dataframe_weekly, row_count_weekly

        except Exception as exc:  # pylint: disable=broad-exception-caught
            if attempt_weekly < max_retries_weekly - 1:
                time.sleep(retry_delay_weekly)
                continue
            context.log.error(
                f"FPO Weekly | Error reading {file_weekly.name}: {exc}"
            )
            return False, pd.DataFrame(), 0

    return False, pd.DataFrame(), 0


def _upload_csv_to_s3_weekly(
    s3_resource: s3.S3Resource,
    s3_path_weekly: str,
    csv_bytes_weekly: io.BytesIO,
    context: AssetExecutionContext,
) -> bool:
    """Upload CSV to S3 for weekly pipeline."""
    try:
        file_def_weekly = FpoWeeklyFileDef(PurePosixPath(s3_path_weekly))
        upload_to_s3(
            s3_resource,
            file_def_weekly,
            file_like_object=csv_bytes_weekly,
        )
        context.log.info(
            f"FPO Weekly | ✓ Uploaded to s3://{BUCKET}/{s3_path_weekly}"
        )
        return True
    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.error(f"FPO Weekly | Upload error: {exc}")
        return False


def _process_single_file_weekly(
    file_weekly: Any,
    s3_resource: s3.S3Resource,
    current_date_folder_weekly: str,
    context: AssetExecutionContext,
) -> bool:
    """Process single file: SharePoint -> transform -> S3."""
    if not file_weekly.name.lower().endswith(
        (".xlsx", ".xls", ".xlsm", ".xlsb")
    ):
        return False

    with FILES_IN_PROGRESS_LOCK_WEEKLY:
        if file_weekly.name in FILES_IN_PROGRESS_WEEKLY:
            return False
        FILES_IN_PROGRESS_WEEKLY.add(file_weekly.name)

    try:
        success_weekly, dataframe_weekly, row_count_weekly = (
            _read_excel_to_dataframe_weekly(file_weekly, context)
        )
        if not success_weekly:
            return False

        dataframe_weekly = clean_dataframe(dataframe_weekly, file_weekly.name)
        dataframe_weekly = _standardize_dataframe_columns_weekly(
            dataframe_weekly,
            context,
        )

        if dataframe_weekly.empty:
            return False

        month_year_weekly = _extract_month_from_filename_weekly(
            file_weekly.name
        )
        s3_path_weekly = _build_s3_path_with_month_and_date_weekly(
            file_weekly.name,
            month_year_weekly,
            current_date_folder_weekly,
        )
        final_filename_weekly = s3_path_weekly.rsplit("/", maxsplit=1)[-1]

        dataframe_weekly["file_name"] = final_filename_weekly

        csv_bytes_weekly = io.BytesIO(
            dataframe_weekly.to_csv(index=False).encode()
        )
        upload_success_weekly = _upload_csv_to_s3_weekly(
            s3_resource,
            s3_path_weekly,
            csv_bytes_weekly,
            context,
        )

        if upload_success_weekly:
            context.log.info(
                f"FPO Weekly | ✓ {file_weekly.name} ({row_count_weekly} rows)"
            )

        return upload_success_weekly

    finally:
        with FILES_IN_PROGRESS_LOCK_WEEKLY:
            FILES_IN_PROGRESS_WEEKLY.discard(file_weekly.name)


def _process_all_files_weekly(
    files_weekly: List[Any],
    s3_resource: s3.S3Resource,
    current_date_folder_weekly: str,
    context: AssetExecutionContext,
) -> Tuple[int, int]:
    """Process weekly files in parallel."""
    processed_count_weekly = 0
    failed_count_weekly = 0
    counts_lock_weekly = Lock()

    max_workers_weekly = (
        min(10, len(files_weekly)) if len(files_weekly) > 1 else 1
    )
    context.log.info(
        f"FPO Weekly | Processing {len(files_weekly)} files "
        f"with {max_workers_weekly} workers"
    )

    with ThreadPoolExecutor(max_workers=max_workers_weekly) as executor_weekly:
        future_to_file_weekly = {
            executor_weekly.submit(
                _process_single_file_weekly,
                single_file_weekly,
                s3_resource,
                current_date_folder_weekly,
                context,
            ): single_file_weekly
            for single_file_weekly in files_weekly
        }

        for future_weekly in as_completed(future_to_file_weekly):
            file_weekly = future_to_file_weekly[future_weekly]
            try:
                if future_weekly.result():
                    with counts_lock_weekly:
                        processed_count_weekly += 1
                else:
                    with counts_lock_weekly:
                        failed_count_weekly += 1
            except Exception as exc:  # pylint: disable=broad-exception-caught
                with counts_lock_weekly:
                    failed_count_weekly += 1
                context.log.error(
                    f"FPO Weekly | Error: {file_weekly.name}: {exc}"
                )

    return processed_count_weekly, failed_count_weekly


@asset
def fpo_weekly_sharepoint_to_s3(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """Extract FPO weekly data from SharePoint and upload to S3."""
    load_dotenv()

    context.log.info("FPO Weekly | Starting SharePoint to S3")

    try:
        current_date_folder_weekly = _get_current_date_folder_weekly()
        context.log.info(
            "FPO Weekly | Current run date folder: "
            f"{current_date_folder_weekly}"
        )
        weekly_folder = _get_sharepoint_weekly_folder(context)
        all_files_weekly = _get_files_from_weekly_folder(
            context, weekly_folder
        )

        if all_files_weekly:
            files_to_process_weekly = all_files_weekly
            files_to_process_names_weekly = [
                file_weekly.name for file_weekly in files_to_process_weekly
            ]
            context.log.info(
                f"FPO Weekly | Files to Process "
                f"({len(files_to_process_names_weekly)}): "
                f"{files_to_process_names_weekly[:10]}"
                f"{'...' if len(files_to_process_names_weekly) > 10 else ''}"
            )
        else:
            context.log.info("FPO Weekly | No files to process")
            return

        processed_count_weekly, failed_count_weekly = (
            _process_all_files_weekly(
                files_to_process_weekly,
                s3_resource,
                current_date_folder_weekly,
                context,
            )
        )

        context.log.info(
            f"FPO Weekly | Summary: {len(all_files_weekly)} total, "
            f"{processed_count_weekly} success, {failed_count_weekly} failed"
        )

    except Exception as exc:
        context.log.error(f"FPO Weekly | Error: {exc}", exc_info=True)
        raise


def _get_all_s3_files_weekly(
    s3_resource: s3.S3Resource,
    context: AssetExecutionContext,
    current_date_folder_weekly: str,
) -> List[Tuple[str, Any]]:
    """Get all S3 files for the current run-date folder."""
    s3_client = s3_resource.get_client()
    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=BUCKET, Prefix=FPO_WEEKLY_S3_BASE_PATH)

    file_data_weekly: List[Tuple[str, Any]] = []
    for page in pages:
        for obj in page.get("Contents", []):
            key_weekly = obj["Key"]
            if not key_weekly.endswith(".csv"):
                continue

            relative_path_weekly = key_weekly[
                len(FPO_WEEKLY_S3_BASE_PATH) :
            ].lstrip("/")
            path_parts_weekly = relative_path_weekly.split("/")
            if (
                len(path_parts_weekly) < 3
                or path_parts_weekly[1] != current_date_folder_weekly
            ):
                continue
            filename_weekly = relative_path_weekly.split("/")[-1]

            if any(
                invalid_char in filename_weekly
                for invalid_char in [
                    "+",
                    " ",
                    "(",
                    ")",
                    "[",
                    "]",
                    "&",
                    "#",
                ]
            ):
                continue

            file_data_weekly.append(
                (relative_path_weekly, obj["LastModified"])
            )

    context.log.info(
        "FPO Weekly | Found "
        f"{len(file_data_weekly)} CSV files in S3 for date folder "
        f"{current_date_folder_weekly}"
    )
    return file_data_weekly


def _copy_into_table_with_filename_weekly(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    context: AssetExecutionContext,
    connection: Any,
    table_name: str,
    stage_path: str,
    file_format: str,
    file_name_value: str,
) -> None:
    """Copy data into Snowflake with file_name tracking for weekly load."""
    cursor_weekly = connection.cursor()

    data_columns_weekly = [
        col
        for col in FPO_WEEKLY_EXPECTED_COLUMNS
        if col not in ["file_name", "created_timestamp"]
    ]

    column_list_weekly = ", ".join(
        [
            f'"{col}"'
            for col in data_columns_weekly + ["file_name", "created_timestamp"]
        ]
    )
    dollar_columns_weekly = ", ".join(
        [f"${idx + 1}" for idx in range(len(data_columns_weekly))]
    )

    copy_sql_weekly = f"""
        COPY INTO {table_name.upper()} ({column_list_weekly})
        FROM (
            SELECT {dollar_columns_weekly}, '{file_name_value}', CURRENT_TIMESTAMP()
            FROM '{stage_path}'
        )
        FILE_FORMAT = (FORMAT_NAME = '{file_format}');
    """

    context.log.info(
        f"FPO Weekly | Executing COPY INTO for file: {file_name_value}"
    )
    context.log.info(f"FPO Weekly | SQL Statement: {copy_sql_weekly.strip()}")
    try:
        cursor_weekly.execute(copy_sql_weekly)
        result_weekly = cursor_weekly.fetchall()

        context.log.info(f"FPO Weekly | Snowflake Response: {result_weekly}")

        if result_weekly and len(result_weekly[0]) > 1:
            context.log.info(
                f"FPO Weekly | ✓ Loaded {result_weekly[0][1]} rows from {file_name_value}"
            )
    finally:
        cursor_weekly.close()


def _create_or_replace_table_weekly(
    context: AssetExecutionContext,
    connection: Any,
    table_name: str,
    column_list: List[str],
) -> None:
    """Rebuild target table from scratch using CREATE OR REPLACE TABLE."""
    cursor_weekly = connection.cursor()
    columns_def_weekly = ", ".join([f'"{col}" VARCHAR' for col in column_list])
    create_stmt_weekly = (
        f"CREATE OR REPLACE TABLE {table_name} ({columns_def_weekly});"
    )

    try:
        context.log.info(
            "FPO Weekly | Rebuilding table "
            f"{table_name} with {len(column_list)} columns"
        )
        context.log.info(f"FPO Weekly | SQL Statement: {create_stmt_weekly}")
        cursor_weekly.execute(create_stmt_weekly)
    finally:
        cursor_weekly.close()


def _setup_snowflake_objects_weekly(
    stage_params_weekly: StageParams,
    file_format_params_weekly: FileFormatParams,
    context: AssetExecutionContext,
) -> bool:
    """Create Snowflake stage and file formats for weekly load."""
    try:
        create_stage_in_snowflake(stage_params_weekly)
        create_file_formats(file_format_params_weekly)
        return True
    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.error(f"FPO Weekly | Setup error: {exc}", exc_info=True)
        return False


def _load_data_to_table_weekly(
    context: AssetExecutionContext,
    connection: Any,
    s3_resource: s3.S3Resource,
) -> bool:
    """Load all weekly data from S3 to Snowflake using full refresh."""
    try:
        current_date_folder_weekly = _get_current_date_folder_weekly()
        context.log.info(
            "FPO Weekly | Loading current run date folder: "
            f"{current_date_folder_weekly}"
        )
        s3_file_data_weekly = _get_all_s3_files_weekly(
            s3_resource,
            context,
            current_date_folder_weekly,
        )
        if not s3_file_data_weekly:
            context.log.info(
                "FPO Weekly | No files in S3 for current run date"
            )
            return False

        context.log.info(
            f"FPO Weekly | Rebuilding table: {FPO_WEEKLY_TABLE_NAME}"
        )
        context.log.info(
            "FPO Weekly | Table columns "
            f"({len(FPO_WEEKLY_EXPECTED_COLUMNS)}): "
            f"{FPO_WEEKLY_EXPECTED_COLUMNS[:5]}..."
        )
        _create_or_replace_table_weekly(
            context,
            connection,
            FPO_WEEKLY_TABLE_NAME,
            FPO_WEEKLY_EXPECTED_COLUMNS,
        )
        context.log.info(
            f"FPO Weekly | ✓ Table {FPO_WEEKLY_TABLE_NAME} rebuilt"
        )

        for idx_weekly, (s3_file_path_weekly, _) in enumerate(
            s3_file_data_weekly,
            1,
        ):
            filename_weekly = s3_file_path_weekly.split("/")[-1]
            stage_path_weekly = (
                f"@{FPO_WEEKLY_STAGE_NAME}/{s3_file_path_weekly}"
            )

            context.log.info(
                f"FPO Weekly | [{idx_weekly}/{len(s3_file_data_weekly)}] "
                f"Loading {filename_weekly}"
            )

            _copy_into_table_with_filename_weekly(
                context,
                connection,
                FPO_WEEKLY_TABLE_NAME,
                stage_path_weekly,
                SKIP_HEADER_FILE_FORMAT,
                filename_weekly,
            )

        context.log.info(
            f"FPO Weekly | ✓ Loaded {len(s3_file_data_weekly)} files"
        )
        return True

    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.error(f"FPO Weekly | Load error: {exc}", exc_info=True)
        return False


@asset(deps=["fpo_weekly_sharepoint_to_s3"])
def fpo_weekly_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """Load FPO weekly data from S3 to Snowflake."""
    load_dotenv()

    context.log.info("FPO Weekly | Starting S3 to Snowflake")

    with snowflake.get_connection() as connection:
        set_database_and_schema(
            connection,
            context.log,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )

        stage_params_weekly = StageParams(
            logger=context.log,
            s3_resource=s3_resource,
            connection=connection,
            stage_name=FPO_WEEKLY_STAGE_NAME,
            s3_path=FPO_WEEKLY_S3_BASE_PATH,
        )

        file_format_params_weekly = FileFormatParams(
            context=context,
            connection=connection,
            parse_format=PARSE_HEADER_FILE_FORMAT,
            skip_format=SKIP_HEADER_FILE_FORMAT,
        )

        if not _setup_snowflake_objects_weekly(
            stage_params_weekly,
            file_format_params_weekly,
            context,
        ):
            raise RuntimeError("Failed to setup Snowflake objects")

        if not _load_data_to_table_weekly(context, connection, s3_resource):
            raise RuntimeError("Failed to load data")

        context.log.info("FPO Weekly | ✓ S3 to Snowflake complete")
