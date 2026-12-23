"""Config-driven VAVE ingestion assets (SharePoint -> S3 -> Snowflake)."""

# pylint: disable=too-few-public-methods
# pylint: disable=too-many-arguments,too-many-positional-arguments
# pylint: disable=too-many-locals,line-too-long

import datetime
import io
import os
import time
from pathlib import PurePosixPath
from typing import Any, Optional, cast

import pandas as pd
import requests
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource
from dotenv import load_dotenv
from office365.runtime import client_request_exception

from dagster import AssetExecutionContext, asset
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
    PARSE_HEADER_FILE_FORMAT,
    SKIP_HEADER_FILE_FORMAT,
    VAVE_INGESTION_CONFIGS,
)
from sharkninja.apac_supply_chain.resources.utils import (
    FileFormatParams,
    StageParams,
    TableParams,
    clean_dataframe,
    create_file_formats,
    create_single_table_from_date_folder,
    create_stage_in_snowflake,
    generate_s3_flat_path,
    get_all_s3_file_names,
    get_logger,
    get_sharepoint_resource,
    get_sharepoint_site,
    log_current_db_info,
    set_database_and_schema,
)
from sharkninja.common.constants import BUCKET
from sharkninja.common.division import FileDef
from sharkninja.common.utils import upload_to_s3


class VAVEFileDef(FileDef):
    """Temporary subclass to safely instantiate FileDef for VAVE uploads."""

    def __init__(self, path: PurePosixPath):
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "extension", "csv")


def _get_current_date_folder() -> str:
    return datetime.date.today().strftime("%Y-%m-%d")


def _resolve_sharepoint_folder(
    context: AssetExecutionContext,
    site_name: str,
    folder_path: str,
) -> Any:
    sharepoint = get_sharepoint_resource(context)
    site = get_sharepoint_site(context, sharepoint, site_name)
    documents = site.lists["Documents"]  # type: ignore[attr-defined]
    folder = documents.drive.root.get_by_path(folder_path).get().execute_query()  # type: ignore[attr-defined]
    return folder


def _find_matching_file(
    files: list[Any],
    file_name: str,
    match_type: str,
) -> Optional[Any]:
    if match_type == "prefix":
        matched = [f for f in files if f.name.startswith(file_name)]
    else:
        matched = [f for f in files if f.name == file_name]

    if not matched:
        return None

    try:
        return max(matched, key=lambda f: f.last_modified_date_time)
    except (AttributeError, TypeError):
        return matched[0]


def _read_excel_by_config(
    context: AssetExecutionContext,
    file_stream: io.BytesIO,
    source_file_name: str,
    config: dict[str, Any],
    sheet_name: str,
    excel_column_range: str,
) -> pd.DataFrame:
    header_row = _find_header_row_by_config(
        context=context,
        file_stream=file_stream,
        source_file_name=source_file_name,
        config=config,
        sheet_name=sheet_name,
    )

    file_stream.seek(0)
    context.log.info(
        "VAVE | Reading file '%s' sheet '%s' with columns %s (header_row=%s)",
        source_file_name,
        sheet_name,
        excel_column_range,
        header_row if header_row is not None else 0,
    )
    return pd.read_excel(
        file_stream,
        sheet_name=sheet_name,
        header=header_row if header_row is not None else 0,
        usecols=excel_column_range,
        engine="openpyxl",
    )


def _get_header_detection_columns(config: dict[str, Any]) -> list[str]:
    """Return configured header-detection columns (normalized, non-empty)."""
    configured_columns = config.get("header_detection_columns")
    if isinstance(configured_columns, list):
        parsed = [
            str(column).strip().lower()
            for column in configured_columns
            if str(column).strip()
        ]
        if parsed:
            return parsed

    configured_single = config.get("header_detection_column")
    if isinstance(configured_single, str) and configured_single.strip():
        return [configured_single.strip().lower()]

    # Default to Home Environment behavior.
    return ["ve creator"]


def _find_header_row_by_config(
    context: AssetExecutionContext,
    file_stream: io.BytesIO,
    source_file_name: str,
    config: dict[str, Any],
    sheet_name: str,
) -> Optional[int]:
    """Find header row by scanning top rows for configured column names."""
    target_columns = _get_header_detection_columns(config)

    try:
        file_stream.seek(0)
        preview_df = pd.read_excel(
            file_stream,
            sheet_name=sheet_name,
            header=None,
            nrows=30,
            engine="openpyxl",
        )

        for row_index in range(len(preview_df)):
            row_values = (
                preview_df.iloc[row_index]
                .astype(str)
                .str.strip()
                .str.lower()
                .tolist()
            )
            if any(target in row_values for target in target_columns):
                context.log.info(
                    "VAVE | [%s] Found header row at index %d for file '%s', sheet '%s' using columns %s",
                    config.get("config_name", "unknown"),
                    row_index,
                    source_file_name,
                    sheet_name,
                    target_columns,
                )
                return row_index

        context.log.warning(
            "VAVE | [%s] Header row not detected for file '%s', sheet '%s'. Falling back to row 0. Targets=%s",
            config.get("config_name", "unknown"),
            source_file_name,
            sheet_name,
            target_columns,
        )
        return None
    except Exception as exc:  # pylint: disable=broad-except
        context.log.warning(
            "VAVE | [%s] Failed header detection for file '%s', sheet '%s': %s. Falling back to row 0.",
            config.get("config_name", "unknown"),
            source_file_name,
            sheet_name,
            exc,
        )
        return None


def _download_sharepoint_file_for_vave(
    context: AssetExecutionContext,
    config: dict[str, Any],
    max_retries: int = 8,
    base_delay: int = 2,
) -> tuple[io.BytesIO, str]:
    config_name = str(config["config_name"])
    file_name_to_match = str(config["sharepoint_file_name"])
    match_type = str(config.get("file_name_match_type", "exact"))
    last_error: Exception | None = None

    for attempt in range(max_retries):
        try:
            folder = _resolve_sharepoint_folder(
                context,
                site_name=str(config["sharepoint_site_name"]),
                folder_path=str(config["sharepoint_folder_path"]),
            )
            files = folder.get_files().execute_query()  # type: ignore[attr-defined]
            selected_file = _find_matching_file(
                files=files,
                file_name=file_name_to_match,
                match_type=match_type,
            )

            if not selected_file:
                raise FileNotFoundError(
                    f"No matching file found for '{file_name_to_match}' ({match_type})"
                )

            file_stream = io.BytesIO()
            selected_file.download(file_stream).execute_query()  # type: ignore[attr-defined]
            file_stream.seek(0)
            return file_stream, str(selected_file.name)
        except requests.exceptions.HTTPError as exc:
            status_code = exc.response.status_code if exc.response else None
            if status_code not in (429, 500, 502, 503, 504):
                raise RuntimeError(
                    f"VAVE | [{config_name}] Download failed for '{file_name_to_match}' with HTTP {status_code}: {exc}"
                ) from exc
            last_error = exc
        except FileNotFoundError as exc:
            raise RuntimeError(f"VAVE | [{config_name}] {exc}") from exc
        except client_request_exception.ClientRequestException as exc:
            status_code = getattr(exc.response, "status_code", None)
            if status_code not in (429, 500, 502, 503, 504):
                raise RuntimeError(
                    f"VAVE | [{config_name}] Download failed for '{file_name_to_match}' with SharePoint error {status_code}: {exc}"
                ) from exc
            last_error = exc
        except requests.exceptions.RequestException as exc:
            last_error = exc

        delay = min(base_delay * (2**attempt), 30)
        context.log.warning(
            "VAVE | [%s] Download retry %d/%d for '%s'. Waiting %d seconds. Last error: %s",
            config_name,
            attempt + 1,
            max_retries,
            file_name_to_match,
            delay,
            last_error,
        )
        time.sleep(delay)

    if last_error is None:
        raise RuntimeError(
            f"VAVE | [{config_name}] Failed to download '{file_name_to_match}' after {max_retries} retries."
        )

    raise RuntimeError(
        f"VAVE | [{config_name}] Failed to download '{file_name_to_match}' after {max_retries} retries. Last error: {last_error}"
    ) from last_error


def _get_configured_sheets(config: dict[str, Any]) -> list[str]:
    sheet_names_value = config.get("sheet_names")
    if isinstance(sheet_names_value, list):
        sheet_names_list = cast(list[object], sheet_names_value)
        parsed = [
            str(sheet).strip()
            for sheet in sheet_names_list
            if str(sheet).strip()
        ]
        if parsed:
            return parsed
    elif isinstance(sheet_names_value, str):
        parsed = [s.strip() for s in sheet_names_value.split(",") if s.strip()]
        if parsed:
            return parsed

    sheet_name_value = config.get("sheet_name")
    if isinstance(sheet_name_value, list):
        sheet_name_list = cast(list[object], sheet_name_value)
        parsed = [
            str(sheet).strip()
            for sheet in sheet_name_list
            if str(sheet).strip()
        ]
        if parsed:
            return parsed
    elif isinstance(sheet_name_value, str):
        single_sheet = sheet_name_value.strip()
        if single_sheet:
            return [single_sheet]

    raise ValueError(
        f"VAVE config '{config.get('config_name', 'unknown')}' must define "
        "'sheet_name' or 'sheet_names'."
    )


def _build_sheet_output_file_name(
    original_file_name: str, sheet_name: str
) -> str:
    base_name, extension = os.path.splitext(original_file_name)
    safe_sheet_name = "".join(
        character if character.isalnum() else "_"
        for character in sheet_name.strip()
    )
    safe_sheet_name = safe_sheet_name.strip("_") or "sheet"
    resolved_extension = extension or ".xlsx"
    return f"{base_name}__{safe_sheet_name}{resolved_extension}"


def _upload_dataframe_to_s3(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    df: pd.DataFrame,
    s3_path: str,
) -> None:
    csv_bytes = io.BytesIO(df.to_csv(index=False).encode())
    file_def = VAVEFileDef(PurePosixPath(s3_path))
    upload_to_s3(s3_resource, file_def, file_like_object=csv_bytes)
    context.log.info("VAVE | Uploaded to s3://%s/%s", BUCKET, s3_path)


def _align_dataframes_to_union_columns(
    dataframes: list[pd.DataFrame],
) -> tuple[list[pd.DataFrame], list[str]]:
    union_columns: list[str] = []
    for dataframe in dataframes:
        for column in dataframe.columns.tolist():
            if column not in union_columns:
                union_columns.append(column)

    aligned_dataframes = [
        dataframe.reindex(columns=union_columns) for dataframe in dataframes
    ]
    return aligned_dataframes, union_columns


@asset
def vave_sharepoint_to_s3(
    context: AssetExecutionContext, s3_resource: s3.S3Resource
):
    """Extract configured VAVE files from SharePoint and upload them to S3."""
    load_dotenv()
    date_folder = _get_current_date_folder()

    context.log.info(
        "VAVE | Starting SharePoint to S3 for %d configured tracker(s).",
        len(VAVE_INGESTION_CONFIGS),
    )

    failed_configs: list[str] = []
    succeeded_configs: list[str] = []

    for config in VAVE_INGESTION_CONFIGS:
        config_name = config["config_name"]
        try:
            configured_sheets = _get_configured_sheets(config)
            folder = _resolve_sharepoint_folder(
                context,
                site_name=config["sharepoint_site_name"],
                folder_path=config["sharepoint_folder_path"],
            )
            files = folder.get_files().execute_query()  # type: ignore[attr-defined]

            selected_file = _find_matching_file(
                files=files,
                file_name=config["sharepoint_file_name"],
                match_type=config.get("file_name_match_type", "exact"),
            )
            if not selected_file:
                context.log.warning(
                    "VAVE | [%s] No matching file found for '%s' (%s).",
                    config_name,
                    config["sharepoint_file_name"],
                    config.get("file_name_match_type", "exact"),
                )
                continue

            context.log.info(
                "VAVE | [%s] Downloading SharePoint file once: '%s'",
                config_name,
                selected_file.name,
            )
            downloaded_file_stream, source_file_name = (
                _download_sharepoint_file_for_vave(
                    context=context,
                    config=config,
                )
            )

            prepared_sheet_payloads: list[dict[str, Any]] = []

            for sheet_name in configured_sheets:
                try:
                    raw_df = _read_excel_by_config(
                        context=context,
                        file_stream=downloaded_file_stream,
                        source_file_name=source_file_name,
                        config=config,
                        sheet_name=sheet_name,
                        excel_column_range=config["excel_column_range"],
                    )
                    if raw_df.empty:
                        context.log.warning(
                            "VAVE | [%s] Extracted dataframe is empty for file '%s', sheet '%s'.",
                            config_name,
                            source_file_name,
                            sheet_name,
                        )
                        continue

                    output_file_name = _build_sheet_output_file_name(
                        source_file_name, sheet_name
                    )
                    cleaned_df = clean_dataframe(raw_df, output_file_name)
                    cleaned_df["sheet_name"] = sheet_name

                    prepared_sheet_payloads.append(
                        {
                            "sheet_name": sheet_name,
                            "output_file_name": output_file_name,
                            "dataframe": cleaned_df,
                        }
                    )
                except Exception as sheet_exc:  # pylint: disable=broad-except
                    context.log.error(
                        "VAVE | [%s] Failed sheet '%s' for file '%s': %s",
                        config_name,
                        sheet_name,
                        source_file_name,
                        sheet_exc,
                        exc_info=True,
                    )
                    continue

            if not prepared_sheet_payloads:
                context.log.warning(
                    "VAVE | [%s] No non-empty sheets to upload for file '%s'.",
                    config_name,
                    source_file_name,
                )
                continue

            aligned_dataframes, union_columns = (
                _align_dataframes_to_union_columns(
                    [
                        payload["dataframe"]
                        for payload in prepared_sheet_payloads
                    ]
                )
            )

            context.log.info(
                "VAVE | [%s] Normalized %d sheet(s) to %d column(s): %s",
                config_name,
                len(prepared_sheet_payloads),
                len(union_columns),
                union_columns,
            )

            for payload, aligned_df in zip(
                prepared_sheet_payloads, aligned_dataframes
            ):
                s3_path = generate_s3_flat_path(
                    base_path=config["s3_base_path"],
                    file_name=payload["output_file_name"],
                    date_folder=date_folder,
                )
                _upload_dataframe_to_s3(
                    context, s3_resource, aligned_df, s3_path
                )

            succeeded_configs.append(config_name)

        except Exception as exc:  # pylint: disable=broad-except
            context.log.error(
                "VAVE | [%s] SharePoint -> S3 failed: %s",
                config_name,
                exc,
                exc_info=True,
            )
            failed_configs.append(config_name)
            continue

    context.log.info(
        "VAVE | SharePoint to S3 summary | succeeded=%d (%s) | failed=%d (%s)",
        len(succeeded_configs),
        succeeded_configs,
        len(failed_configs),
        failed_configs,
    )

    context.log.info("VAVE | Finished SharePoint to S3.")


@asset(deps=["vave_sharepoint_to_s3"])
def vave_s3_to_snowflake(
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
):
    """Load configured VAVE files from S3 into dedicated Snowflake tables."""
    load_dotenv()
    date_folder = _get_current_date_folder()
    logger = get_logger("vave_snowflake_asset")

    with snowflake.get_connection() as connection:
        set_database_and_schema(
            connection,
            logger,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )
        log_current_db_info(connection, context)

        file_format_params = FileFormatParams(
            context=context,
            connection=connection,
            parse_format=PARSE_HEADER_FILE_FORMAT,
            skip_format=SKIP_HEADER_FILE_FORMAT,
        )
        create_file_formats(file_format_params)

        loaded_configs: list[str] = []
        skipped_configs: list[str] = []
        failed_configs: list[str] = []

        for config in VAVE_INGESTION_CONFIGS:
            config_name = config["config_name"]
            table_name = config["table_name"]
            s3_base_path = config["s3_base_path"]
            stage_name = f"{table_name}_stage"
            full_s3_path = f"{s3_base_path}/{date_folder}"

            run_files = get_all_s3_file_names(
                context=context,
                prefix=full_s3_path,
                s3_resource=s3_resource,
            )
            if not run_files:
                context.log.warning(
                    "VAVE | Skipping config '%s' because no files landed in s3://%s/%s",
                    config_name,
                    BUCKET,
                    full_s3_path,
                )
                skipped_configs.append(config_name)
                continue

            context.log.info(
                "VAVE | Loading config '%s' to table '%s'.",
                config_name,
                table_name,
            )
            try:
                stage_params = StageParams(
                    logger=logger,
                    s3_resource=s3_resource,
                    connection=connection,
                    stage_name=stage_name,
                    s3_path=s3_base_path,
                )
                create_stage_in_snowflake(stage_params)

                table_params = TableParams(
                    context=context,
                    connection=connection,
                    category_name=table_name,
                    stage_name=stage_name,
                    parse_format=PARSE_HEADER_FILE_FORMAT,
                    skip_format=SKIP_HEADER_FILE_FORMAT,
                    full_s3_path=full_s3_path,
                    date_folder=date_folder,
                    report_name="VAVE_GENERIC",
                )

                result = create_single_table_from_date_folder(
                    params=table_params,
                    s3_resource=s3_resource,
                    table_name=table_name,
                )
                context.log.info(
                    "VAVE | [%s] files found=%d, files loaded=%d",
                    config_name,
                    result["files_found"],
                    result["files_loaded"],
                )
                loaded_configs.append(config_name)
            except Exception as exc:  # pylint: disable=broad-except
                context.log.error(
                    "VAVE | [%s] S3 -> Snowflake failed: %s",
                    config_name,
                    exc,
                    exc_info=True,
                )
                failed_configs.append(config_name)
                continue

        context.log.info(
            "VAVE | S3 to Snowflake summary | loaded=%d (%s) | skipped_no_files=%d (%s) | failed=%d (%s)",
            len(loaded_configs),
            loaded_configs,
            len(skipped_configs),
            skipped_configs,
            len(failed_configs),
            failed_configs,
        )

    context.log.info("VAVE | Finished S3 to Snowflake.")
