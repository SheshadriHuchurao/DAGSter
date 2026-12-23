"""Tariff Dagster assets for SharePoint -> S3 -> Snowflake."""

import datetime
import io
from pathlib import PurePosixPath
from typing import Any, Dict, List, Optional

import pandas as pd
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource
from dotenv import load_dotenv
from snowflake.connector.errors import DatabaseError

from dagster import AssetExecutionContext, AssetIn, AssetKey, asset
from sharkninja.apac_supply_chain.assets.tariff import (
    SnowflakeLoadConfig as LaborSnowflakeLoadConfig,
)
from sharkninja.apac_supply_chain.assets.tariff import (
    SnowflakeRuntime as LaborSnowflakeRuntime,
)
from sharkninja.apac_supply_chain.assets.tariff import (
    TariffFileDef as LaborFileDef,
)
from sharkninja.apac_supply_chain.assets.tariff import TariffRun as LaborRun
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
    PARSE_HEADER_FILE_FORMAT,
    SKIP_HEADER_FILE_FORMAT,
    TARIFF_ALLOWED_SHEET_CHARS_REGEX,
    TARIFF_FORCED_LABOR_DAILY_S3_BASE_PATH,
    TARIFF_FORCED_LABOR_DAILY_SF_STAGE_NAME,
    TARIFF_FORCED_LABOR_DAILY_SF_TABLE_PREFIX,
    TARIFF_FORCED_LABOR_HISTORY_S3_BASE_PATH,
    TARIFF_FORCED_LABOR_HISTORY_SF_STAGE_NAME,
    TARIFF_FORCED_LABOR_HISTORY_SF_TABLE_NAME,
    TARIFF_FORCED_LABOR_ROOT_FOLDER,
    TARIFF_FORCED_LABOR_SP_SITE_NAME,
    TARIFF_SP_FILE_PREFIX,
)
from sharkninja.apac_supply_chain.resources.etl import (
    get_current_utc_date_folder,
    sanitize_sheet_name_with_regex,
    sort_files_by_trailing_yyyymmdd,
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
    generate_s3_path,
    get_logger,
    get_sharepoint_resource,
    get_sharepoint_site,
    log_current_db_info,
    set_database_and_schema,
)
from sharkninja.common.constants import BUCKET
from sharkninja.common.utils import upload_to_s3

LABOR_REQUIRED_HEADER_COLUMNS = ["brand name", "product", "sku"]


def _get_labor_sharepoint_site(
    labor_context: AssetExecutionContext,
) -> Any:
    """Return forced labor SharePoint site object."""
    sharepoint_labor = get_sharepoint_resource(labor_context)
    labor_site = get_sharepoint_site(
        labor_context, sharepoint_labor, TARIFF_FORCED_LABOR_SP_SITE_NAME
    )
    labor_context.log.info(
        "Forced Labor Tariff | Connected to SharePoint site: %s",
        TARIFF_FORCED_LABOR_SP_SITE_NAME,
    )
    return labor_site


def _get_labor_documents_folder(
    labor_context: AssetExecutionContext,
    labor_site: Any,
) -> Any:
    """Return the UATFolder Documents root folder object."""
    labor_documents = labor_site.lists["Documents"]
    labor_root_folders = (
        labor_documents.drive.root.get_folders().execute_query()
    )
    labor_root_folder = next(
        (
            labor_folder
            for labor_folder in labor_root_folders
            if labor_folder.name == TARIFF_FORCED_LABOR_ROOT_FOLDER
        ),
        None,
    )
    if not labor_root_folder:
        raise ValueError(
            f"Root folder '{TARIFF_FORCED_LABOR_ROOT_FOLDER}' not found."
        )

    labor_context.log.info(
        "Forced Labor Tariff | Root folder accessed successfully: %s",
        TARIFF_FORCED_LABOR_ROOT_FOLDER,
    )
    return labor_root_folder


def _get_labor_files(
    labor_root_folder: Any,
    labor_context: AssetExecutionContext,
) -> List[Any]:
    """Return forced labor files sorted by suffix date then modified time."""
    all_labor_files = labor_root_folder.get_files().execute_query()
    matching_labor_files = [
        file_obj
        for file_obj in all_labor_files
        if file_obj.name.startswith(TARIFF_SP_FILE_PREFIX)
    ]
    if not matching_labor_files:
        labor_context.log.warning(
            "Forced Labor Tariff | No files found starting with '%s'",
            TARIFF_SP_FILE_PREFIX,
        )
        return []

    ordered_labor_files = sort_files_by_trailing_yyyymmdd(matching_labor_files)
    labor_context.log.info(
        "Forced Labor Tariff | Found %s matching file(s)",
        len(ordered_labor_files),
    )
    return ordered_labor_files


def _read_labor_sheet(
    labor_file_stream: io.BytesIO,
    labor_sheet_name: str,
    labor_file_name: str,
    labor_context: AssetExecutionContext,
) -> pd.DataFrame:
    """Read one sheet using header detection based on any required column."""
    labor_file_stream.seek(0)
    labor_preview_df = pd.read_excel(
        labor_file_stream,
        sheet_name=labor_sheet_name,
        header=None,
        nrows=50,
        engine="openpyxl",
    )
    labor_header_row = 0
    labor_header_found = False
    normalized_labor_required = {
        column.strip().lower() for column in LABOR_REQUIRED_HEADER_COLUMNS
    }
    for labor_row_index in range(len(labor_preview_df)):
        labor_row_values = {
            str(value).strip().lower()
            for value in labor_preview_df.iloc[labor_row_index].tolist()
            if pd.notna(value)
        }
        if normalized_labor_required.intersection(labor_row_values):
            labor_header_row = labor_row_index
            labor_header_found = True
            break

    if not labor_header_found:
        labor_context.log.warning(
            "Forced Labor Tariff | No header row found for '%s:%s', "
            "using row 0",
            labor_file_name,
            labor_sheet_name,
        )

    labor_context.log.info(
        "Forced Labor Tariff | Detected header row for '%s:%s' as %s",
        labor_file_name,
        labor_sheet_name,
        labor_header_row,
    )

    labor_file_stream.seek(0)
    return pd.read_excel(
        labor_file_stream,
        sheet_name=labor_sheet_name,
        header=labor_header_row,
        engine="openpyxl",
    )


def _read_valid_labor_sheets(
    labor_file_stream: io.BytesIO,
    labor_file_name: str,
    labor_context: AssetExecutionContext,
) -> Dict[str, pd.DataFrame]:
    """Read workbook and return only non-empty sheets."""
    labor_file_stream.seek(0)
    labor_workbook = pd.ExcelFile(labor_file_stream, engine="openpyxl")
    valid_labor_sheets: Dict[str, pd.DataFrame] = {}

    for workbook_sheet_name in labor_workbook.sheet_names:
        labor_sheet_name = str(workbook_sheet_name)
        labor_sheet_df = _read_labor_sheet(
            labor_file_stream,
            labor_sheet_name,
            labor_file_name,
            labor_context,
        )
        if labor_sheet_df.empty or labor_sheet_df.isna().all().all():
            labor_context.log.warning(
                "Forced Labor Tariff | Skipping sheet '%s': empty/all-null",
                labor_sheet_name,
            )
            continue

        valid_labor_sheets[labor_sheet_name] = labor_sheet_df
        labor_context.log.info(
            "Forced Labor Tariff | Sheet '%s': %s rows, %s columns",
            labor_sheet_name,
            len(labor_sheet_df),
            len(labor_sheet_df.columns),
        )

    return valid_labor_sheets


def _upload_labor_dataframe_to_s3(
    labor_run: LaborRun,
    labor_dataframe: pd.DataFrame,
    labor_s3_path: str,
    upload_name_labor: str,
) -> bool:
    """Upload DataFrame to S3 as CSV bytes."""
    labor_file_def = LaborFileDef(PurePosixPath(labor_s3_path))
    labor_csv_bytes = io.BytesIO(labor_dataframe.to_csv(index=False).encode())

    try:
        upload_to_s3(
            labor_run.s3_resource,
            labor_file_def,
            file_like_object=labor_csv_bytes,
        )
    except RuntimeError as error:
        labor_run.context.log.error(
            "Forced Labor Tariff | Upload failed for '%s': %s",
            upload_name_labor,
            error,
            exc_info=True,
        )
        return False

    labor_run.context.log.info(
        "Forced Labor Tariff | Uploaded '%s' to s3://%s/%s",
        upload_name_labor,
        BUCKET,
        labor_s3_path,
    )
    return True


def _process_single_labor_sheet(
    labor_run: LaborRun,
    source_file_name: str,
    labor_sheet_name: str,
    labor_sheet_df: pd.DataFrame,
) -> bool:
    """Clean and upload one sheet."""
    labor_cleaned_df = clean_dataframe(labor_sheet_df, source_file_name)
    labor_cleaned_df["sheet_name"] = labor_sheet_name

    labor_data_columns = [
        col
        for col in labor_cleaned_df.columns
        if col not in {"file_name", "created_timestamp", "sheet_name"}
    ]
    if not labor_data_columns:
        labor_run.context.log.warning(
            "Forced Labor Tariff | Skipping sheet '%s': no data columns",
            labor_sheet_name,
        )
        return False

    sanitized_sheet_labor = sanitize_sheet_name_with_regex(
        labor_sheet_name,
        TARIFF_ALLOWED_SHEET_CHARS_REGEX,
    )
    labor_file_name = (
        f"global_tariff__{sanitized_sheet_labor}__{labor_run.timestamp}.csv"
    )
    labor_s3_path = generate_s3_path(
        TARIFF_FORCED_LABOR_DAILY_S3_BASE_PATH,
        sanitized_sheet_labor,
        labor_file_name,
        labor_run.current_date_folder,
    )
    return _upload_labor_dataframe_to_s3(
        labor_run,
        labor_cleaned_df,
        labor_s3_path,
        labor_sheet_name,
    )


def _discover_labor_sheet_folders(
    labor_runtime: LaborSnowflakeRuntime,
) -> List[str]:
    """Discover first-level folders under forced-labor S3 prefix."""
    folder_paginator = labor_runtime.s3_resource.get_client().get_paginator(
        "list_objects_v2"
    )
    paged_results = folder_paginator.paginate(
        Bucket=BUCKET,
        Prefix=f"{TARIFF_FORCED_LABOR_DAILY_S3_BASE_PATH}/",
        Delimiter="/",
    )

    discovered_folders: set[str] = set()
    for page in paged_results:
        common_prefixes = page.get("CommonPrefixes", [])
        for prefix in common_prefixes:
            folder_name = prefix.get("Prefix", "").rstrip("/").split("/")[-1]
            if folder_name:
                discovered_folders.add(folder_name)

    ordered_folders = sorted(discovered_folders)
    labor_runtime.context.log.info(
        "Forced Labor Tariff | Discovered %s sheet folder(s)",
        len(ordered_folders),
    )
    return ordered_folders


def _load_labor_folder_to_snowflake(
    labor_runtime: LaborSnowflakeRuntime,
    labor_config: LaborSnowflakeLoadConfig,
    labor_folder: str,
    labor_table_name: str,
) -> bool:
    """Load one S3 folder/date partition into one Snowflake table."""
    labor_full_s3_path = (
        f"{labor_config.s3_base_path}/{labor_folder}/"
        f"{labor_runtime.current_date_folder}"
    )
    labor_date_folder = f"{labor_folder}/{labor_runtime.current_date_folder}"

    labor_table_params = TableParams(
        context=labor_runtime.context,
        connection=labor_runtime.connection,
        category_name=labor_table_name,
        stage_name=labor_config.stage_name,
        parse_format=PARSE_HEADER_FILE_FORMAT,
        skip_format=SKIP_HEADER_FILE_FORMAT,
        full_s3_path=labor_full_s3_path,
        date_folder=labor_date_folder,
        report_name=labor_config.report_name,
    )
    labor_load_result = create_single_table_from_date_folder(
        labor_table_params,
        labor_runtime.s3_resource,
        table_name=labor_table_name,
    )
    return labor_load_result["files_loaded"] > 0


def _load_labor_to_snowflake(
    labor_context: AssetExecutionContext,
    labor_s3_resource: s3.S3Resource,
    labor_snowflake: SnowflakeResource,
    labor_config: LaborSnowflakeLoadConfig,
    current_date_folder_override: Optional[str] = None,
) -> None:
    """Shared S3 -> Snowflake orchestration for forced labor assets."""
    labor_logger = get_logger()
    labor_current_date_folder = (
        current_date_folder_override or get_current_utc_date_folder()
    )

    with labor_snowflake.get_connection() as labor_connection:
        set_database_and_schema(
            labor_connection,
            labor_logger,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )
        log_current_db_info(labor_connection, labor_context)

        labor_runtime = LaborSnowflakeRuntime(
            context=labor_context,
            connection=labor_connection,
            s3_resource=labor_s3_resource,
            current_date_folder=labor_current_date_folder,
        )

        try:
            create_stage_in_snowflake(
                StageParams(
                    logger=labor_logger,
                    s3_resource=labor_s3_resource,
                    connection=labor_connection,
                    stage_name=labor_config.stage_name,
                    s3_path=labor_config.s3_base_path,
                )
            )
            create_file_formats(
                FileFormatParams(
                    context=labor_context,
                    connection=labor_connection,
                    parse_format=PARSE_HEADER_FILE_FORMAT,
                    skip_format=SKIP_HEADER_FILE_FORMAT,
                )
            )
        except (DatabaseError, RuntimeError) as error:
            labor_context.log.error(
                "Forced Labor Tariff | Snowflake setup failed: %s",
                error,
                exc_info=True,
            )
            return

        if labor_config.table_name and labor_config.fixed_folder:
            loaded = _load_labor_folder_to_snowflake(
                labor_runtime,
                labor_config,
                labor_config.fixed_folder,
                labor_config.table_name.upper(),
            )
            if not loaded:
                labor_context.log.warning(
                    "Forced Labor Tariff | No files loaded for table '%s'",
                    labor_config.table_name.upper(),
                )
            return

        if not labor_config.table_prefix:
            raise ValueError(
                "table_prefix is required for dynamic sheet loads"
            )

        labor_loaded_count = 0
        labor_failed_count = 0
        for labor_folder in _discover_labor_sheet_folders(labor_runtime):
            labor_table_name = (
                f"{labor_config.table_prefix}{labor_folder}".upper()
            )
            if _load_labor_folder_to_snowflake(
                labor_runtime,
                labor_config,
                labor_folder,
                labor_table_name,
            ):
                labor_loaded_count += 1
            else:
                labor_failed_count += 1

        labor_context.log.info(
            "Forced Labor Tariff | Snowflake load summary: loaded=%s failed=%s",
            labor_loaded_count,
            labor_failed_count,
        )


@asset
def tariff_forced_labor_sharepoint_to_s3(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> str:
    """Extract latest tariff workbook from SharePoint and upload each sheet."""
    load_dotenv()
    labor_run = LaborRun(
        context,
        s3_resource,
        get_current_utc_date_folder(),
        datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H%M%S"),
    )

    labor_site = _get_labor_sharepoint_site(context)
    labor_root_folder = _get_labor_documents_folder(context, labor_site)
    labor_files = _get_labor_files(labor_root_folder, context)
    if not labor_files:
        return labor_run.current_date_folder

    labor_latest_file = labor_files[0]
    context.log.info(
        "Forced Labor Tariff | Downloading latest file: %s",
        labor_latest_file.name,
    )
    labor_file_stream = download_sharepoint_file(labor_latest_file)
    labor_valid_sheets = _read_valid_labor_sheets(
        labor_file_stream,
        labor_latest_file.name,
        context,
    )
    if not labor_valid_sheets:
        context.log.warning("Forced Labor Tariff | No valid sheets found.")
        return labor_run.current_date_folder

    processed_labor = 0
    skipped_labor = 0
    for labor_sheet_name, labor_sheet_df in labor_valid_sheets.items():
        if _process_single_labor_sheet(
            labor_run,
            labor_latest_file.name,
            labor_sheet_name,
            labor_sheet_df,
        ):
            processed_labor += 1
        else:
            skipped_labor += 1

    context.log.info(
        "Forced Labor Tariff | S3 extraction summary: processed=%s skipped=%s",
        processed_labor,
        skipped_labor,
    )
    return labor_run.current_date_folder


@asset(
    deps=["tariff_forced_labor_sharepoint_to_s3"],
    ins={
        "tariff_forced_labor_sharepoint_to_s3_output": AssetIn(
            key=AssetKey("tariff_forced_labor_sharepoint_to_s3")
        )
    },
)
def tariff_forced_labor_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
    tariff_forced_labor_sharepoint_to_s3_output: str,
) -> None:
    """Load latest tariff sheet CSVs from S3 into Snowflake tables."""
    load_dotenv()
    labor_config = LaborSnowflakeLoadConfig(
        TARIFF_FORCED_LABOR_DAILY_SF_STAGE_NAME,
        TARIFF_FORCED_LABOR_DAILY_S3_BASE_PATH,
        "TARIFF_FORCED_LABOR",
        table_prefix=TARIFF_FORCED_LABOR_DAILY_SF_TABLE_PREFIX,
    )
    _load_labor_to_snowflake(
        context,
        s3_resource,
        snowflake,
        labor_config,
        current_date_folder_override=tariff_forced_labor_sharepoint_to_s3_output,
    )


@asset
def tariff_forced_labor_history_sharepoint_to_s3(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> str:
    """Extract all tariff workbooks and upload one combined history CSV."""
    load_dotenv()
    labor_run = LaborRun(
        context,
        s3_resource,
        get_current_utc_date_folder(),
        datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H%M%S"),
    )

    labor_site = _get_labor_sharepoint_site(context)
    labor_root_folder = _get_labor_documents_folder(context, labor_site)
    labor_files = _get_labor_files(labor_root_folder, context)
    if not labor_files:
        return labor_run.current_date_folder

    labor_history_frames: List[pd.DataFrame] = []
    for labor_file_obj in labor_files:
        labor_valid_sheets = _read_valid_labor_sheets(
            download_sharepoint_file(labor_file_obj),
            labor_file_obj.name,
            context,
        )

        for labor_sheet_name, labor_sheet_df in labor_valid_sheets.items():
            labor_cleaned_df = clean_dataframe(
                labor_sheet_df, labor_file_obj.name
            )
            labor_cleaned_df["sheet_name"] = labor_sheet_name
            labor_cleaned_df["source_file_name"] = labor_file_obj.name
            labor_cleaned_df["source_last_modified"] = (
                labor_file_obj.properties.get("lastModifiedDateTime", "")
            )
            labor_history_frames.append(labor_cleaned_df)

    if not labor_history_frames:
        context.log.warning(
            "Forced Labor Tariff History | No valid history rows found."
        )
        return labor_run.current_date_folder

    labor_history_df = pd.concat(
        labor_history_frames,
        ignore_index=True,
        sort=False,
    )
    labor_history_s3_path = generate_s3_path(
        TARIFF_FORCED_LABOR_HISTORY_S3_BASE_PATH,
        "all_files",
        f"tariff_history__{labor_run.timestamp}.csv",
        labor_run.current_date_folder,
    )

    if _upload_labor_dataframe_to_s3(
        labor_run,
        labor_history_df,
        labor_history_s3_path,
        "tariff_history",
    ):
        context.log.info(
            "Forced Labor Tariff History | Combined rows=%s output=s3://%s/%s",
            len(labor_history_df),
            BUCKET,
            labor_history_s3_path,
        )
    return labor_run.current_date_folder


@asset(
    deps=["tariff_forced_labor_history_sharepoint_to_s3"],
    ins={
        "tariff_forced_labor_history_sharepoint_to_s3_output": AssetIn(
            key=AssetKey("tariff_forced_labor_history_sharepoint_to_s3")
        )
    },
)
def tariff_forced_labor_history_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
    tariff_forced_labor_history_sharepoint_to_s3_output: str,
) -> None:
    """Load combined tariff history CSV from S3 into Snowflake."""
    load_dotenv()
    labor_config = LaborSnowflakeLoadConfig(
        TARIFF_FORCED_LABOR_HISTORY_SF_STAGE_NAME,
        TARIFF_FORCED_LABOR_HISTORY_S3_BASE_PATH,
        "TARIFF_FORCED_LABOR_HISTORY",
        table_name=TARIFF_FORCED_LABOR_HISTORY_SF_TABLE_NAME,
        fixed_folder="all_files",
    )
    _load_labor_to_snowflake(
        context,
        s3_resource,
        snowflake,
        labor_config,
        current_date_folder_override=tariff_forced_labor_history_sharepoint_to_s3_output,
    )
