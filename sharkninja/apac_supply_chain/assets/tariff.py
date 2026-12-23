"""Tariff Dagster assets for SharePoint -> S3 -> Snowflake."""

import datetime
import io
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any, Dict, List, Optional

import pandas as pd
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource
from dotenv import load_dotenv
from snowflake.connector.errors import DatabaseError

from dagster import AssetExecutionContext, AssetIn, AssetKey, asset
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
    PARSE_HEADER_FILE_FORMAT,
    SKIP_HEADER_FILE_FORMAT,
    TARIFF_ALLOWED_SHEET_CHARS_REGEX,
    TARIFF_HISTORY_S3_BASE_PATH,
    TARIFF_HISTORY_SF_STAGE_NAME,
    TARIFF_HISTORY_SF_TABLE_NAME,
    TARIFF_S3_BASE_PATH,
    TARIFF_SF_STAGE_NAME,
    TARIFF_SF_TABLE_PREFIX,
    TARIFF_SP_FILE_PREFIX,
    TARIFF_SP_SITE_REL,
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
from sharkninja.common.division import FileDef
from sharkninja.common.utils import upload_to_s3

REQUIRED_HEADER_COLUMNS = ["brand name", "product", "sku"]


class TariffFileDef(FileDef):
    """Concrete file definition used by upload_to_s3."""

    def __init__(self, path: PurePosixPath):
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "extension", "csv")

    def s3_path_tariff(self) -> str:
        """Return S3 path as string for logging/debugging."""
        return str(self.path)

    def file_extension_tariff(self) -> str:
        """Return file extension used for this file definition."""
        return self.extension


@dataclass(frozen=True)
class TariffRun:
    """Runtime values for SharePoint -> S3 flow."""

    context: AssetExecutionContext
    s3_resource: s3.S3Resource
    current_date_folder: str
    timestamp: str


@dataclass(frozen=True)
class SnowflakeLoadConfig:
    """Config for S3 -> Snowflake flow."""

    stage_name: str
    s3_base_path: str
    report_name: str
    table_prefix: Optional[str] = None
    table_name: Optional[str] = None
    fixed_folder: Optional[str] = None


@dataclass(frozen=True)
class SnowflakeRuntime:
    """Runtime values for S3 -> Snowflake flow."""

    context: AssetExecutionContext
    connection: Any
    s3_resource: s3.S3Resource
    current_date_folder: str


def _get_tariff_sharepoint_site_tariff(
    context_tariff: AssetExecutionContext,
) -> Any:
    """Return Tariff SharePoint site object."""
    sharepoint_tariff = get_sharepoint_resource(context_tariff)
    site_tariff = get_sharepoint_site(
        context_tariff, sharepoint_tariff, TARIFF_SP_SITE_REL
    )
    context_tariff.log.info(
        "Tariff Report | Connected to SharePoint site: %s", TARIFF_SP_SITE_REL
    )
    return site_tariff


def _get_tariff_files_tariff(
    site_tariff: Any,
    context_tariff: AssetExecutionContext,
) -> List[Any]:
    """Return tariff files sorted by suffix date then modified time."""
    all_files = site_tariff.drive.root.get_files().execute_query()
    matching = [
        f for f in all_files if f.name.startswith(TARIFF_SP_FILE_PREFIX)
    ]
    if not matching:
        context_tariff.log.warning(
            "Tariff Report | No files found starting with '%s'",
            TARIFF_SP_FILE_PREFIX,
        )
        return []

    ordered = sort_files_by_trailing_yyyymmdd(matching)
    context_tariff.log.info(
        "Tariff Report | Found %s matching file(s)", len(ordered)
    )
    return ordered


def _read_sheet_tariff(
    file_stream_tariff: io.BytesIO,
    sheet_name_tariff: str,
    file_name_tariff: str,
    context_tariff: AssetExecutionContext,
) -> pd.DataFrame:
    """Read one sheet using header detection based on any required column."""
    file_stream_tariff.seek(0)
    preview_df = pd.read_excel(
        file_stream_tariff,
        sheet_name=sheet_name_tariff,
        header=None,
        nrows=50,
        engine="openpyxl",
    )
    header_row = 0
    normalized_required = {
        column.strip().lower() for column in REQUIRED_HEADER_COLUMNS
    }
    for row_index in range(min(len(preview_df), 50)):
        row_values = {
            str(value).strip().lower()
            for value in preview_df.iloc[row_index].tolist()
            if pd.notna(value)
        }
        if normalized_required.intersection(row_values):
            header_row = row_index
            break

    context_tariff.log.info(
        "Tariff Report | Detected header row for '%s:%s' as %s",
        file_name_tariff,
        sheet_name_tariff,
        header_row,
    )

    file_stream_tariff.seek(0)
    return pd.read_excel(
        file_stream_tariff,
        sheet_name=sheet_name_tariff,
        header=header_row,
        engine="openpyxl",
    )


def _read_valid_sheets_tariff(
    file_stream_tariff: io.BytesIO,
    file_name_tariff: str,
    context_tariff: AssetExecutionContext,
) -> Dict[str, pd.DataFrame]:
    """Read workbook and return only non-empty sheets."""
    file_stream_tariff.seek(0)
    workbook = pd.ExcelFile(file_stream_tariff, engine="openpyxl")
    valid_sheets: Dict[str, pd.DataFrame] = {}

    for sheet_name in workbook.sheet_names:
        sheet_df = _read_sheet_tariff(
            file_stream_tariff,
            sheet_name,
            file_name_tariff,
            context_tariff,
        )
        if sheet_df.empty or sheet_df.isna().all().all():
            context_tariff.log.warning(
                "Tariff Report | Skipping sheet '%s': empty/all-null",
                sheet_name,
            )
            continue

        valid_sheets[sheet_name] = sheet_df
        context_tariff.log.info(
            "Tariff Report | Sheet '%s': %s rows, %s columns",
            sheet_name,
            len(sheet_df),
            len(sheet_df.columns),
        )

    return valid_sheets


def _upload_dataframe_to_s3_tariff(
    run_tariff: TariffRun,
    dataframe_tariff: pd.DataFrame,
    s3_path_tariff: str,
    upload_name_tariff: str,
) -> bool:
    """Upload DataFrame to S3 as CSV bytes."""
    file_def = TariffFileDef(PurePosixPath(s3_path_tariff))
    csv_bytes = io.BytesIO(dataframe_tariff.to_csv(index=False).encode())

    try:
        upload_to_s3(
            run_tariff.s3_resource,
            file_def,
            file_like_object=csv_bytes,
        )
    except RuntimeError as error:
        run_tariff.context.log.error(
            "Tariff Report | Upload failed for '%s': %s",
            upload_name_tariff,
            error,
            exc_info=True,
        )
        return False

    run_tariff.context.log.info(
        "Tariff Report | Uploaded '%s' to s3://%s/%s",
        upload_name_tariff,
        BUCKET,
        s3_path_tariff,
    )
    return True


def _process_single_sheet_tariff(
    run_tariff: TariffRun,
    source_file_name: str,
    sheet_name_tariff: str,
    sheet_df_tariff: pd.DataFrame,
) -> bool:
    """Clean and upload one sheet."""
    cleaned_df = clean_dataframe(sheet_df_tariff, source_file_name)
    cleaned_df["sheet_name"] = sheet_name_tariff

    data_columns = [
        col
        for col in cleaned_df.columns
        if col not in {"file_name", "created_timestamp", "sheet_name"}
    ]
    if not data_columns:
        run_tariff.context.log.warning(
            "Tariff Report | Skipping sheet '%s': no data columns",
            sheet_name_tariff,
        )
        return False

    sanitized_sheet = sanitize_sheet_name_with_regex(
        sheet_name_tariff,
        TARIFF_ALLOWED_SHEET_CHARS_REGEX,
    )
    file_name = f"global_tariff__{sanitized_sheet}__{run_tariff.timestamp}.csv"
    s3_path = generate_s3_path(
        TARIFF_S3_BASE_PATH,
        sanitized_sheet,
        file_name,
        run_tariff.current_date_folder,
    )
    return _upload_dataframe_to_s3_tariff(
        run_tariff,
        cleaned_df,
        s3_path,
        sheet_name_tariff,
    )


def _discover_sheet_folders_tariff(
    runtime_tariff: SnowflakeRuntime,
) -> List[str]:
    """Discover first-level folders under the tariff base S3 prefix."""
    paginator = runtime_tariff.s3_resource.get_client().get_paginator(
        "list_objects_v2"
    )
    pages = paginator.paginate(
        Bucket=BUCKET,
        Prefix=f"{TARIFF_S3_BASE_PATH}/",
        Delimiter="/",
    )

    folders: set[str] = set()
    for page in pages:
        for prefix in page.get("CommonPrefixes", []):
            folder = prefix.get("Prefix", "").rstrip("/").split("/")[-1]
            if folder:
                folders.add(folder)

    ordered = sorted(folders)
    runtime_tariff.context.log.info(
        "Tariff Report | Discovered %s sheet folder(s)",
        len(ordered),
    )
    return ordered


def _load_folder_to_snowflake_tariff(
    runtime_tariff: SnowflakeRuntime,
    config_tariff: SnowflakeLoadConfig,
    folder_tariff: str,
    table_name_tariff: str,
) -> bool:
    """Load one S3 folder/date partition into one Snowflake table."""
    full_s3_path = (
        f"{config_tariff.s3_base_path}/{folder_tariff}/"
        f"{runtime_tariff.current_date_folder}"
    )
    date_folder = f"{folder_tariff}/{runtime_tariff.current_date_folder}"

    params = TableParams(
        context=runtime_tariff.context,
        connection=runtime_tariff.connection,
        category_name=table_name_tariff,
        stage_name=config_tariff.stage_name,
        parse_format=PARSE_HEADER_FILE_FORMAT,
        skip_format=SKIP_HEADER_FILE_FORMAT,
        full_s3_path=full_s3_path,
        date_folder=date_folder,
        report_name=config_tariff.report_name,
    )
    result = create_single_table_from_date_folder(
        params,
        runtime_tariff.s3_resource,
        table_name=table_name_tariff,
    )
    return result["files_loaded"] > 0


def _load_tariff_to_snowflake(
    context_tariff: AssetExecutionContext,
    s3_resource_tariff: s3.S3Resource,
    snowflake_tariff: SnowflakeResource,
    config_tariff: SnowflakeLoadConfig,
    current_date_folder_override: Optional[str] = None,
) -> None:
    """Shared S3 -> Snowflake orchestration for tariff assets."""
    logger_tariff = get_logger()
    current_date_folder = (
        current_date_folder_override or get_current_utc_date_folder()
    )

    with snowflake_tariff.get_connection() as connection_tariff:
        set_database_and_schema(
            connection_tariff,
            logger_tariff,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )
        log_current_db_info(connection_tariff, context_tariff)

        runtime = SnowflakeRuntime(
            context=context_tariff,
            connection=connection_tariff,
            s3_resource=s3_resource_tariff,
            current_date_folder=current_date_folder,
        )

        try:
            create_stage_in_snowflake(
                StageParams(
                    logger=logger_tariff,
                    s3_resource=s3_resource_tariff,
                    connection=connection_tariff,
                    stage_name=config_tariff.stage_name,
                    s3_path=config_tariff.s3_base_path,
                )
            )
            create_file_formats(
                FileFormatParams(
                    context=context_tariff,
                    connection=connection_tariff,
                    parse_format=PARSE_HEADER_FILE_FORMAT,
                    skip_format=SKIP_HEADER_FILE_FORMAT,
                )
            )
        except (DatabaseError, RuntimeError) as error:
            context_tariff.log.error(
                "Tariff Report | Snowflake setup failed: %s",
                error,
                exc_info=True,
            )
            return

        if config_tariff.table_name and config_tariff.fixed_folder:
            loaded = _load_folder_to_snowflake_tariff(
                runtime,
                config_tariff,
                config_tariff.fixed_folder,
                config_tariff.table_name.upper(),
            )
            if not loaded:
                context_tariff.log.warning(
                    "Tariff Report | No files loaded for table '%s'",
                    config_tariff.table_name.upper(),
                )
            return

        if not config_tariff.table_prefix:
            raise ValueError(
                "table_prefix is required for dynamic sheet loads"
            )

        loaded_count = 0
        failed_count = 0
        for folder in _discover_sheet_folders_tariff(runtime):
            table_name = f"{config_tariff.table_prefix}{folder}".upper()
            if _load_folder_to_snowflake_tariff(
                runtime, config_tariff, folder, table_name
            ):
                loaded_count += 1
            else:
                failed_count += 1

        context_tariff.log.info(
            "Tariff Report | Snowflake load summary: loaded=%s failed=%s",
            loaded_count,
            failed_count,
        )


@asset
def tariff_sharepoint_to_s3(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> str:
    """Extract latest tariff workbook from SharePoint and upload each sheet."""
    load_dotenv()
    run_tariff = TariffRun(
        context,
        s3_resource,
        get_current_utc_date_folder(),
        datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H%M%S"),
    )

    site_tariff = _get_tariff_sharepoint_site_tariff(context)
    files_tariff = _get_tariff_files_tariff(site_tariff, context)
    if not files_tariff:
        return run_tariff.current_date_folder

    latest_file = files_tariff[0]
    context.log.info(
        "Tariff Report | Downloading latest file: %s", latest_file.name
    )
    file_stream = download_sharepoint_file(latest_file)
    valid_sheets = _read_valid_sheets_tariff(
        file_stream, latest_file.name, context
    )
    if not valid_sheets:
        context.log.warning("Tariff Report | No valid sheets found.")
        return run_tariff.current_date_folder

    processed = 0
    skipped = 0
    for sheet_name, sheet_df in valid_sheets.items():
        if _process_single_sheet_tariff(
            run_tariff, latest_file.name, sheet_name, sheet_df
        ):
            processed += 1
        else:
            skipped += 1

    context.log.info(
        "Tariff Report | S3 extraction summary: processed=%s skipped=%s",
        processed,
        skipped,
    )
    return run_tariff.current_date_folder


@asset(
    deps=["tariff_sharepoint_to_s3"],
    ins={
        "tariff_sharepoint_to_s3_output": AssetIn(
            key=AssetKey("tariff_sharepoint_to_s3")
        )
    },
)
def tariff_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
    tariff_sharepoint_to_s3_output: str,
) -> None:
    """Load latest tariff sheet CSVs from S3 into Snowflake tables."""
    load_dotenv()
    config = SnowflakeLoadConfig(
        TARIFF_SF_STAGE_NAME,
        TARIFF_S3_BASE_PATH,
        "TARIFF",
        table_prefix=TARIFF_SF_TABLE_PREFIX,
    )
    _load_tariff_to_snowflake(
        context,
        s3_resource,
        snowflake,
        config,
        current_date_folder_override=tariff_sharepoint_to_s3_output,
    )


@asset
def tariff_history_sharepoint_to_s3(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> str:
    """Extract all tariff workbooks and upload one combined history CSV."""
    load_dotenv()
    run_tariff = TariffRun(
        context,
        s3_resource,
        get_current_utc_date_folder(),
        datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H%M%S"),
    )

    site_tariff = _get_tariff_sharepoint_site_tariff(context)
    files_tariff = _get_tariff_files_tariff(site_tariff, context)
    if not files_tariff:
        return run_tariff.current_date_folder

    history_frames: List[pd.DataFrame] = []
    for file_obj in files_tariff:
        valid_sheets = _read_valid_sheets_tariff(
            download_sharepoint_file(file_obj),
            file_obj.name,
            context,
        )

        for sheet_name, sheet_df in valid_sheets.items():
            cleaned_df = clean_dataframe(sheet_df, file_obj.name)
            cleaned_df["sheet_name"] = sheet_name
            cleaned_df["source_file_name"] = file_obj.name
            cleaned_df["source_last_modified"] = file_obj.properties.get(
                "lastModifiedDateTime", ""
            )
            history_frames.append(cleaned_df)

    if not history_frames:
        context.log.warning("Tariff History | No valid history rows found.")
        return run_tariff.current_date_folder

    history_df = pd.concat(history_frames, ignore_index=True, sort=False)
    history_s3_path = generate_s3_path(
        TARIFF_HISTORY_S3_BASE_PATH,
        "all_files",
        f"tariff_history__{run_tariff.timestamp}.csv",
        run_tariff.current_date_folder,
    )

    if _upload_dataframe_to_s3_tariff(
        run_tariff,
        history_df,
        history_s3_path,
        "tariff_history",
    ):
        context.log.info(
            "Tariff History | Combined rows=%s output=s3://%s/%s",
            len(history_df),
            BUCKET,
            history_s3_path,
        )
    return run_tariff.current_date_folder


@asset(
    deps=["tariff_history_sharepoint_to_s3"],
    ins={
        "tariff_history_sharepoint_to_s3_output": AssetIn(
            key=AssetKey("tariff_history_sharepoint_to_s3")
        )
    },
)
def tariff_history_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
    tariff_history_sharepoint_to_s3_output: str,
) -> None:
    """Load combined tariff history CSV from S3 into Snowflake."""
    load_dotenv()
    config = SnowflakeLoadConfig(
        TARIFF_HISTORY_SF_STAGE_NAME,
        TARIFF_HISTORY_S3_BASE_PATH,
        "TARIFF_HISTORY",
        table_name=TARIFF_HISTORY_SF_TABLE_NAME,
        fixed_folder="all_files",
    )
    _load_tariff_to_snowflake(
        context,
        s3_resource,
        snowflake,
        config,
        current_date_folder_override=tariff_history_sharepoint_to_s3_output,
    )
