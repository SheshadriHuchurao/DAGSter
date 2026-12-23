"""CAT Source unified DAGster assets (SharePoint -> S3 -> Snowflake).

This module implements a *unified* daily run workflow:

- Discover files under all SharePoint category folders (nested folders allowed).
- For the run date, upload all processed files to S3 under a *single* prefix:
    s3://<bucket>/<CAT_REPORT_S3_BASE_PATH>/<date_folder>/
    (flat - category is not included in the S3 key)
- In Snowflake, create/reuse exactly one table for the domain.
  - Infer schema from the *latest* file in the date folder.
  - COPY INTO the single table for every file in the date folder.

This preserves the existing parsing/validation behavior from `apac_cat_source.py`
except for the unified S3 layout and single-table load.
"""

import datetime
import io
import os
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
    CAT_SOURCE_REQUIRED_COLUMNS,
    CAT_SOURCE_SNOWFLAKE_TABLE,
    PARSE_HEADER_FILE_FORMAT,
    SKIP_HEADER_FILE_FORMAT,
)
from sharkninja.apac_supply_chain.resources.utils import (
    FileFormatParams,
    StageParams,
    TableParams,
    clean_dataframe,
    create_file_formats,
    create_single_table_from_date_folder,
    create_stage_in_snowflake,
    download_sharepoint_file,
    generate_s3_flat_path,
    get_cat_sharepoint_helper,
    get_logger,
    get_sharepoint_files,
    log_current_db_info,
    set_database_and_schema,
)
from sharkninja.common.constants import BUCKET
from sharkninja.common.division import FileDef
from sharkninja.common.utils import upload_to_s3


def get_current_date_folder_cat() -> str:
    """Return current date+timestamp folder for this run.

    Format: YYYYMMDD_HHMMSS
    Both SharePoint->S3 and S3->Snowflake assets should use the same folder for a single run.
    """
    return datetime.datetime.now().strftime("%Y%m%d_%H%M%S")


class CatFileDef(FileDef):  # pylint: disable=too-few-public-methods
    """Temporary subclass to safely instantiate FileDef for CAT."""

    def __init__(self, path: PurePosixPath):
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "extension", "csv")


def _validate_file_prefix_cat(
    file_obj: Any, context: AssetExecutionContext
) -> bool:
    if not file_obj.name.startswith(CAT_REPORT_FILE_PREFIX):
        context.log.debug(
            f"CAT Unified | Skipping file {file_obj.name} (prefix mismatch)"
        )
        return False
    return True


def _validate_action_log_sheet_exists_cat(
    xls: pd.ExcelFile,
    file_name: str,
    context: AssetExecutionContext,
) -> bool:
    if "Action Log" not in xls.sheet_names:
        context.log.warning(
            f"CAT Unified | Skipping {file_name}: 'Action Log' sheet not found"
        )
        return False
    return True


def _convert_to_csv_bytes(df: pd.DataFrame) -> io.BytesIO:
    return io.BytesIO(df.to_csv(index=False).encode())


def _unique_name_in_run(file_name: str, seen: dict[str, int]) -> str:
    """Ensure a stable unique file name within a single run.

    Flattening category folders can cause collisions (same file name across categories).
    If collision occurs, append _<n> before extension.
    """

    if file_name not in seen:
        seen[file_name] = 0
        return file_name

    seen[file_name] += 1
    base, ext = os.path.splitext(file_name)
    return f"{base}_{seen[file_name]}{ext}"


def _process_single_file_to_s3(  # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals,too-many-return-statements,too-many-branches,too-many-statements
    file_obj: Any,
    category_folder_name: str,
    s3_resource: s3.S3Resource,
    date_folder: str,
    context: AssetExecutionContext,
    seen_s3_names: dict[str, int],
) -> bool:
    try:
        if not _validate_file_prefix_cat(file_obj, context):
            return False

        context.log.info(f"CAT Unified | Downloading file: {file_obj.name}")
        file_stream = download_sharepoint_file(file_obj)

        # Try reading with openpyxl, with fallback for corrupted styles
        try:
            xls = pd.ExcelFile(file_stream, engine="openpyxl")
        except (IndexError, KeyError) as style_error:
            context.log.warning(
                f"CAT Unified | Style parsing error for {file_obj.name}, "
                f"retrying with read_only mode: {style_error}"
            )
            # Reset the stream and retry with read_only mode to bypass style parsing
            file_stream.seek(0)
            try:
                # Use openpyxl directly with read_only mode to bypass style issues
                wb = load_workbook(
                    file_stream,
                    read_only=True,
                    data_only=True,
                    keep_links=False,
                    rich_text=False,
                )

                # Check if Action Log sheet exists
                if "Action Log" not in wb.sheetnames:
                    context.log.warning(
                        f"CAT Unified | Skipping {file_obj.name}: 'Action Log' sheet not found"
                    )
                    wb.close()
                    return False

                # Read the sheet data
                ws = wb["Action Log"]
                data = list(ws.values)
                wb.close()

                # Convert to DataFrame
                if data:
                    full_df = pd.DataFrame(data[1:], columns=data[0])
                else:
                    context.log.warning(
                        f"CAT Unified | Skipping {file_obj.name}: 'Action Log' sheet is empty"
                    )
                    return False

                # Skip the ExcelFile validation and jump directly to processing
                cleaned_df = clean_dataframe(full_df, file_obj.name)
                cleaned_df["category_folder"] = category_folder_name

                missing_cols = [
                    col
                    for col in CAT_SOURCE_REQUIRED_COLUMNS
                    if col not in cleaned_df.columns
                ]
                if missing_cols:
                    context.log.warning(
                        f"CAT Unified | {file_obj.name} missing columns "
                        f"(filled with NULL): {missing_cols}"
                    )
                    for col in missing_cols:
                        cleaned_df[col] = pd.NA

                # Keep only required columns and preserve the defined order.
                cleaned_df = cleaned_df[CAT_SOURCE_REQUIRED_COLUMNS]

                # Flat S3 landing: <base>/<date>/<file>.csv
                s3_key = generate_s3_flat_path(
                    CAT_REPORT_S3_BASE_PATH, file_obj.name, date_folder
                )

                # Ensure uniqueness within the run (avoid overwriting on collisions)
                dir_prefix = s3_key.rsplit("/", 1)[0]
                file_leaf = s3_key.rsplit("/", 1)[-1]
                unique_leaf = _unique_name_in_run(file_leaf, seen_s3_names)
                s3_key = f"{dir_prefix}/{unique_leaf}"

                csv_bytes = _convert_to_csv_bytes(cleaned_df)
                file_def = CatFileDef(PurePosixPath(s3_key))
                upload_to_s3(s3_resource, file_def, file_like_object=csv_bytes)

                context.log.info(
                    f"CAT Unified | Uploaded {file_obj.name} to S3://{BUCKET}/{s3_key}"
                )
                return True
            except (
                IndexError,
                OSError,
                ValueError,
                KeyError,
            ) as fallback_error:
                context.log.error(
                    f"CAT Unified | (corrupted file - skipping): {fallback_error}"
                )
                return False

        if not _validate_action_log_sheet_exists_cat(
            xls, file_obj.name, context
        ):
            return False

        try:
            full_df = pd.read_excel(
                xls, sheet_name="Action Log", engine="openpyxl"
            )
        except (IndexError, KeyError) as read_error:
            context.log.warning(
                f"CAT Unified | Failed to read 'Action Log' sheet from {file_obj.name}, "
                f"retrying with read_only mode: {read_error}"
            )
            # Reset and retry with read_only mode using openpyxl directly
            file_stream.seek(0)
            try:
                wb = load_workbook(
                    file_stream,
                    read_only=True,
                    data_only=True,
                    keep_links=False,
                    rich_text=False,
                )
                ws = wb["Action Log"]
                data = list(ws.values)
                wb.close()

                if data:
                    full_df = pd.DataFrame(data[1:], columns=data[0])
                else:
                    context.log.warning(
                        f"CAT Unified | 'Action Log' sheet is empty in {file_obj.name}"
                    )
                    return False
            except (IndexError, OSError, ValueError, KeyError) as final_error:
                context.log.error(
                    f"CAT Unified | Failed to read {file_obj.name} even with "
                    f"read_only mode (corrupted file - skipping): {final_error}"
                )
                return False

        cleaned_df = clean_dataframe(full_df, file_obj.name)

        # Add category folder name as metadata
        cleaned_df["category_folder"] = category_folder_name

        # Enforce the required schema before landing to S3.
        # If a required column is missing in a given file, add it as NULLs.
        missing_cols = [
            col
            for col in CAT_SOURCE_REQUIRED_COLUMNS
            if col not in cleaned_df.columns
        ]
        if missing_cols:
            context.log.warning(
                f"CAT Unified | {file_obj.name} missing columns (filled with NULL): {missing_cols}"
            )
            for col in missing_cols:
                cleaned_df[col] = pd.NA

        # Keep only required columns and preserve the defined order.
        cleaned_df = cleaned_df[CAT_SOURCE_REQUIRED_COLUMNS]

        # Flat S3 landing: <base>/<date>/<file>.csv
        s3_key = generate_s3_flat_path(
            CAT_REPORT_S3_BASE_PATH, file_obj.name, date_folder
        )

        # Ensure uniqueness within the run (avoid overwriting on collisions)
        dir_prefix = s3_key.rsplit("/", 1)[0]
        file_leaf = s3_key.rsplit("/", 1)[-1]
        unique_leaf = _unique_name_in_run(file_leaf, seen_s3_names)
        s3_key = f"{dir_prefix}/{unique_leaf}"

        csv_bytes = _convert_to_csv_bytes(cleaned_df)
        file_def = CatFileDef(PurePosixPath(s3_key))
        upload_to_s3(s3_resource, file_def, file_like_object=csv_bytes)

        context.log.info(
            f"CAT Unified | Uploaded {file_obj.name} to S3://{BUCKET}/{s3_key}"
        )
        return True

    except (FileNotFoundError, RuntimeError) as exc:
        context.log.error(
            f"CAT Unified | Error processing file {file_obj.name}: {exc}",
            exc_info=True,
        )
        return False


@asset
def cat_sharepoint_to_s3_unified(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> str:
    """Unified extraction: SharePoint -> S3 (flat base/date).

    Returns:
        The timestamp folder name used for this run (YYYYMMDD_HHMMSS).
    """

    load_dotenv()
    date_folder = get_current_date_folder_cat()

    context.log.info("=" * 80)
    context.log.info("CAT Unified | STARTING SHAREPOINT -> S3")
    context.log.info(f"CAT Unified | Timestamped folder: {date_folder}")
    context.log.info("=" * 80)

    helper = get_cat_sharepoint_helper(
        context,
        site_name=CAT_REPORT_SHAREPOINT_SITE_NAME,
        root_folder_name=CAT_ROOT_FOLDER,
        sub_folder=CAT_COST_TRACKER_SUB_FOLDER,
    )

    discovered = 0
    processed = 0
    skipped = 0
    seen_s3_names: dict[str, int] = {}

    for category_folder in helper.category_folders:
        # Exclude the folder named 'Commodity - New'
        if category_folder.name.strip().lower() == "commodity - new":
            context.log.info(
                f"CAT Unified | Skipping excluded folder: {category_folder.name}"
            )
            continue

        # Only read files directly under each category folder (no deep traversal)
        files = get_sharepoint_files(category_folder)
        if not files:
            context.log.warning(
                f"CAT Unified | No files found under category folder: {category_folder.name}"
            )
            continue

        context.log.info(
            f"CAT Unified | Category '{category_folder.name}' -> discovered {len(files)} files"
        )
        discovered += len(files)

        for file_obj in files:
            ok = _process_single_file_to_s3(
                file_obj,
                category_folder.name,
                s3_resource,
                date_folder,
                context,
                seen_s3_names,
            )
            if ok:
                processed += 1
            else:
                skipped += 1

    context.log.info("=" * 80)
    context.log.info("CAT Unified | SHAREPOINT -> S3 SUMMARY")
    context.log.info(f"CAT Unified | Total files discovered: {discovered}")
    context.log.info(f"CAT Unified | Total files uploaded:   {processed}")
    context.log.info(f"CAT Unified | Total files skipped:    {skipped}")
    context.log.info("=" * 80)

    return date_folder


def _setup_snowflake_stage_and_formats(
    stage_params: StageParams,
    file_format_params: FileFormatParams,
    context: AssetExecutionContext,
) -> bool:
    try:
        context.log.info("CAT Unified | Creating Snowflake stage...")
        create_stage_in_snowflake(stage_params)
        context.log.info("CAT Unified | Creating file formats...")
        create_file_formats(file_format_params)
        context.log.info("CAT Unified | Snowflake stage + file formats ready")
        return True
    except (DatabaseError, RuntimeError) as exc:
        context.log.error(
            f"CAT Unified | Error creating stage/formats: {exc}", exc_info=True
        )
        return False


@asset
def cat_s3_to_snowflake_unified(  # pylint: disable=redefined-outer-name
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
    cat_sharepoint_to_s3_unified: str,
) -> None:
    """Unified load: S3 (flat base/date) -> Snowflake single table.

    Args:
        cat_sharepoint_to_s3_unified: The timestamp folder name from the upstream asset.
    """

    load_dotenv()
    date_folder = cat_sharepoint_to_s3_unified
    logger = get_logger()

    context.log.info("=" * 80)
    context.log.info("CAT Unified | STARTING S3 -> SNOWFLAKE")
    context.log.info(f"CAT Unified | Timestamped folder: {date_folder}")
    context.log.info(
        f"CAT Unified | Target table: {CAT_SOURCE_SNOWFLAKE_TABLE}"
    )
    context.log.info("=" * 80)

    with snowflake.get_connection() as connection:
        set_database_and_schema(
            connection,
            logger,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )
        log_current_db_info(connection, context)

        stage_params = StageParams(
            logger=logger,
            s3_resource=s3_resource,
            connection=connection,
            stage_name=CAT_REPORT_STAGE_NAME,
            s3_path=CAT_REPORT_S3_BASE_PATH,
        )
        file_format_params = FileFormatParams(
            context=context,
            connection=connection,
            parse_format=PARSE_HEADER_FILE_FORMAT,
            skip_format=SKIP_HEADER_FILE_FORMAT,
        )

        if not _setup_snowflake_stage_and_formats(
            stage_params, file_format_params, context
        ):
            return

        # Flat S3 prefix for the day
        full_s3_prefix = f"{CAT_REPORT_S3_BASE_PATH}/{date_folder}"

        table_params = TableParams(
            context=context,
            connection=connection,
            category_name=CAT_SOURCE_SNOWFLAKE_TABLE,
            stage_name=CAT_REPORT_STAGE_NAME,
            parse_format=PARSE_HEADER_FILE_FORMAT,
            skip_format=SKIP_HEADER_FILE_FORMAT,
            full_s3_path=full_s3_prefix,
            date_folder=date_folder,
            report_name=CAT_SOURCE_SNOWFLAKE_TABLE,
        )

        result = create_single_table_from_date_folder(
            table_params,
            s3_resource,
            table_name=CAT_SOURCE_SNOWFLAKE_TABLE,
        )

        context.log.info("=" * 80)
        context.log.info("CAT Unified | S3 -> SNOWFLAKE SUMMARY")
        context.log.info(
            f"CAT Unified | Files found:  {result['files_found']}"
        )
        context.log.info(
            f"CAT Unified | Files loaded: {result['files_loaded']}"
        )
        context.log.info("=" * 80)
