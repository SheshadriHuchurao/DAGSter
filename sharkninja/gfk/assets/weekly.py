"""In this module are weekly Dagster assets."""

import dataclasses
import datetime
import pathlib
import re
import types
from typing import Any, Final

import dagster_snowflake
import pandas as pd
import requests
from dagster_aws import s3

import dagster
from sharkninja.common import constants, env_id
from sharkninja.gfk import (
    _constants,
    _file_checks,
    _snowflake,
    _startrack_portal,
)
from sharkninja.gfk._constants import DAGSTER_AWS_BUCKET, WEEKLY_STAGE_NAME
from sharkninja.gfk.assets import _common

_STARTRACK_PORTAL: Final = "StarTrack Portal"
_HTTP_OK: Final = 200
_HTTP_BAD_REQUEST: Final = 400
_REGION_NAME: Final = "regionName"
_CSV_EXTENSION: Final = ".csv"
_WEEKLY: Final = "weekly"
_BRAND_FILE_END: Final = "_BRAND.csv"
_BRAND_TABLE_NAME: Final = "brands_weekly_revised"
_ITEM_FILE_END: Final = "_ITEM.csv"
_ITEM_TABLE_NAME: Final = "items_weekly_revised"
_WEEKLY_PERIOD_RULE: Final = _file_checks.PeriodRule(
    column="week",
    pattern=_constants.WEEKLY_PERIOD_PATTERN,
    example="W44 26",
)

# Regex pattern for week number, which appears in the GfK filenames, e.g. "W01 25", "W19 25"
_WEEK_REGEX: Final = re.compile(r"^W(0[1-9]|[1-4][0-9]|5[0-3]) \d{2}$")

# Maps GfK tab-delimited CSV headers to standardised column names.
_CSV_HEADER_TO_COLUMN: Final = types.MappingProxyType(
    {
        "ReportingProductgroup": "domain_product_group",
        "DomainProductgroup": "domain_product_group",
        "SDA TOTAL TYPES": "sda_total_types",
        "ATTRIBUTE 1": "attribute_1",
        "ATTRIBUTE 2": "attribute_2",
        "ATTRIBUTE 3": "attribute_3",
        "ATTRIBUTE 4": "attribute_4",
        "ATTRIBUTE 5": "attribute_5",
        "POWER/BASKET": "power_type_or_basket",
        "Unnamed: 2": "power_type_or_basket",
        "Unnamed: 3": "channel_or_price_band_or_shopping_mode",
        "Unnamed: 7": "analytical_perspective",
        "Channel/Price Segment": "channel_or_price_segment",
        "BRAND": "brand",
        "Item": "item",
        "Period": "week",
        "Country": "country",
        "SALES VALUE <LC>": "sales_value_lc",
        "Sales Value <LC>": "sales_value_lc",
        "SALES UNITS": "sales_units",
        "Sales Units": "sales_units",
        "UNW. DIST": "unw_dist",
        "WGT. DIST": "wgt_dist",
        "SELLING SHOPS": "selling_shops",
        "ITEM": "item",
    }
)


@dataclasses.dataclass(frozen=True)
class CheckedFiles:
    """Contains the directory of the checked weekly files of one run and the failures."""

    staging_dir: pathlib.Path
    failures: list[str]


@dataclasses.dataclass
class _CountrySpecifics:
    """Contains country-specific information for file processing."""

    directory: str
    brand_sheet_name: str
    item_sheet_name: str


_COUNTRY_SPECIFICS: Final = types.MappingProxyType(
    {
        "DE": _CountrySpecifics(
            directory="DE",
            brand_sheet_name="R0_SH0_TH0",
            item_sheet_name="R2_SH0_TH0",
        ),
        "FR": _CountrySpecifics(
            directory="FR",
            brand_sheet_name="1 Brand Level_1 Brand Level_Top",
            item_sheet_name="2 SKU Level_2 SKU Level_Top",
        ),
        "GB": _CountrySpecifics(
            directory="UK",
            brand_sheet_name="01 Brand Level CY",
            item_sheet_name="03 SKU Level CY",
        ),
    }
)

# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(compute_kind=_STARTRACK_PORTAL)
def report_descriptions(
    context: dagster.AssetExecutionContext,
    startrack_portal: _startrack_portal.Resource,
) -> list[dict[str, Any]]:
    """Step 1: Fetch weekly report descriptions from StarTrack Portal."""
    descriptions: list[dict[str, Any]] = []
    page_number = 1
    context.log.info("Fetching report descriptions from StarTrack Portal")
    while True:
        url_end = (
            f"?publishedSinceDaysOffset=21&page={page_number}&pageSize=100"
        )
        try:
            response = startrack_portal.get(url_end)
        except requests.exceptions.RequestException as error:
            context.log.error(
                f"Failed to fetch report descriptions page {page_number}: {error}"
            )
            raise
        if response.status_code == _HTTP_BAD_REQUEST and page_number > 1:
            context.log.info(
                "StarTrack returned 400 for page %s; treating as end of pagination",
                page_number,
            )
            return descriptions
        if response.status_code != _HTTP_OK:
            raise RuntimeError(
                f"StarTrack returned status {response.status_code} "
                f"for report descriptions page {page_number}"
            )
        reports = response.json()
        if not reports:
            return descriptions
        filtered = _filter_weekly_favorited_reports(response)
        descriptions.extend(filtered)
        page_number += 1


@dagster.asset(compute_kind=_STARTRACK_PORTAL)
def documents_in_csv(
    context: dagster.AssetExecutionContext,
    startrack_portal: _startrack_portal.Resource,
    report_descriptions: list[dict[str, Any]],
) -> CheckedFiles:
    """Step 2: Checked CSV files for the latest weekly reports.

    The value gives the run's staging directory and the file-check failures.
    """
    timestamp = _get_current_time()
    current_week = timestamp.strftime("W%W %y")
    latest_weeks_by_region = _get_latest_available_weeks_by_region(
        report_descriptions, context.log
    )
    context.log.info(f"Current week: {current_week}")
    context.log.info(
        "Using latest available report weeks by region: %s",
        latest_weeks_by_region,
    )

    staging_dir = _get_s3_destined_dir(context.run_id)
    failures = []
    for description in report_descriptions:
        downloader = _DocumentDownloader(
            context.log,
            startrack_portal,
            description,
            latest_weeks_by_region,
        )
        try:
            downloader.seek_and_maybe_download(staging_dir)
        except ValueError as error:
            failure = (
                f"{description[_REGION_NAME]} report "
                f"{description['reportId']}: {error}"
            )
            context.log.error(f"Skipping a weekly file. {failure}")
            failures.append(failure)
    return CheckedFiles(staging_dir, failures)


@dagster.asset(compute_kind=constants.S3)
def documents_in_s3(
    context: dagster.AssetExecutionContext,
    gfk_s3_resource: s3.S3Resource,
    documents_in_csv: CheckedFiles,
) -> list[pathlib.Path]:
    """Step 3: Upload the weekly report files to S3."""
    s3_destined_dir = documents_in_csv.staging_dir
    if not s3_destined_dir.is_dir():
        raise RuntimeError(
            f"The staging directory {s3_destined_dir} does not exist. "
            "Run the job again from documents_in_csv."
        )
    context.log.info("Uploading report documents to S3 bucket")
    s3_client = gfk_s3_resource.get_client()
    # S3 path has /Market_data/GFK/weekly/<countries>
    s3_path_start = _get_s3_path_start()
    context.log.debug("S3 path start: %s", s3_path_start)
    relative_paths = []
    for file_path in s3_destined_dir.rglob("*"):
        if file_path.is_file():
            relative_path = file_path.relative_to(s3_destined_dir)
            # `as_posix` ensures a Unix-style path for S3
            s3_key = (s3_path_start / relative_path).as_posix()
            context.log.debug(
                f"Uploading {file_path} to s3://{DAGSTER_AWS_BUCKET}/{s3_key}"
            )
            s3_client.upload_file(str(file_path), DAGSTER_AWS_BUCKET, s3_key)
            relative_paths.append(relative_path)
    return relative_paths


@dagster.asset(compute_kind=constants.SNOWFLAKE)
def brand_table(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    gfk_s3_resource: s3.S3Resource,
    documents_in_s3: list[pathlib.Path],
) -> None:
    """Step 4: Load the weekly brand data from S3 into Snowflake."""
    context.log.info("Creating brand table in Snowflake")
    with snowflake.get_connection() as connection:
        snowflake_client = _snowflake.Client(
            context.log,
            connection,
        )
        snowflake_client.create_and_set_schema()
        stage_dir = _get_s3_path_start()
        snowflake_client.create_stage(
            gfk_s3_resource, stage_dir, WEEKLY_STAGE_NAME
        )
        snowflake_client.create_table_declare_schema(_BRAND_TABLE_NAME)
        snowflake_client.execute_domain_script(
            "alter_table_brands_weekly_revised_drop_not_null"
        )
        snowflake_client.copy_into_table(
            documents_in_s3,
            _BRAND_FILE_END,
            WEEKLY_STAGE_NAME,
            _BRAND_TABLE_NAME,
        )
        _common.log_row_count(connection, _BRAND_TABLE_NAME, context)


# `item_table` depends on `brand_table` because `brand_table` creates the
# shared weekly Snowflake stage. `item_table` reuses that stage and filters
# the staged files down to `_ITEM.csv` entries when issuing COPY INTO.
@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[brand_table],
)
def item_table(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    documents_in_s3: list[pathlib.Path],
    documents_in_csv: CheckedFiles,
) -> None:
    """Step 5: The weekly item data in Snowflake.

    The run fails after the load if a weekly file failed the checks.
    """
    context.log.info("Creating item table in Snowflake")
    with snowflake.get_connection() as connection:
        snowflake_client = _snowflake.Client(
            context.log,
            connection,
        )
        snowflake_client.create_and_set_schema()
        snowflake_client.create_table_declare_schema(_ITEM_TABLE_NAME)
        snowflake_client.copy_into_table(
            documents_in_s3,
            _ITEM_FILE_END,
            WEEKLY_STAGE_NAME,
            _ITEM_TABLE_NAME,
        )
        _common.log_row_count(connection, _ITEM_TABLE_NAME, context)
    failures = documents_in_csv.failures
    if failures:
        raise RuntimeError(
            f"{len(failures)} weekly files failed the checks and "
            f"were not loaded: {'; '.join(failures)}"
        )


def _filter_weekly_favorited_reports(
    api_response: requests.Response,
) -> list[dict[str, object]]:
    """Returns only favorite weekly reports from the API response."""
    reports = api_response.json()
    list_reports = [report for report in reports if report["isFavorite"]]
    weekly_reports = [
        report
        for report in list_reports
        if _WEEK_REGEX.match(report["periodName"])
    ]
    return weekly_reports


def _get_latest_available_weeks_by_region(
    report_descriptions: list[dict[str, Any]],
    logger: dagster.DagsterLogManager | None = None,
) -> dict[str, str]:
    """Returns the latest weekly period available for each report region."""
    week_labels_by_region: dict[str, list[str]] = {}
    for report in report_descriptions:
        region_name = str(report[_REGION_NAME])
        period_name = str(report["periodName"])
        if not _WEEK_REGEX.match(period_name):
            continue
        week_labels_by_region.setdefault(region_name, []).append(period_name)
    if logger is not None:
        logger.info(
            "Available weekly report periods by region: %s",
            week_labels_by_region,
        )
    if not week_labels_by_region:
        raise ValueError(
            "No weekly report periods were available to download."
        )
    return {
        region_name: max(week_labels, key=_parse_week_label)
        for region_name, week_labels in week_labels_by_region.items()
    }


def _parse_week_label(week_label: str) -> tuple[int, int]:
    """Parses a week label like 'W09 26' into sortable year/week integers."""
    match = _WEEK_REGEX.match(week_label)
    if not match:
        raise ValueError(f"Invalid weekly period label: {week_label}")
    week_number, year_suffix = week_label.split()
    return int(year_suffix), int(week_number[1:])


def _get_output_dir() -> pathlib.Path:
    """Returns the path to the output directory.

    The output directory replaces
    "\\\\euro-pro.local\\Shares\\Wakefield\\CommercialFinance\\Data\\Epos Data\\GFKAPI"
    from the original code.
    """
    path = pathlib.Path(__file__).parent.parent.parent.parent / "tmp_gfk"
    path.mkdir(exist_ok=True)
    return path


def _get_s3_destined_dir(run_id: str) -> pathlib.Path:
    """Returns the path to the S3-destined directory of one run.

    Each run has its own directory, so that runs that overlap do not mix
    files.
    """
    output_dir = _get_output_dir()
    s3_destined_dir = output_dir / "s3" / run_id
    s3_destined_dir.mkdir(parents=True, exist_ok=True)
    return s3_destined_dir


class _DocumentDownloader:
    """Seeks and possibly downloads a single report document."""

    def __init__(
        self,
        logger: dagster.DagsterLogManager,
        startrack_portal: _startrack_portal.Resource,
        report_description: dict[str, object],
        latest_weeks_by_region: dict[str, str],
    ):
        """Initializes an instance of this class."""
        self._logger = logger
        self._startrack_portal = startrack_portal
        self._report_description = report_description
        self._latest_weeks_by_region = latest_weeks_by_region

    def seek_and_maybe_download(self, s3_destined_dir: pathlib.Path) -> None:
        """Downloads the report document to the directory if it matches the criteria."""
        self._logger.info(
            "Seeking report for %s", self._report_description[_REGION_NAME]
        )

        if not self._is_for_current_week():
            return

        self._logger.info(
            "Week's file found for %s", self._report_description[_REGION_NAME]
        )
        self._logger.info(
            "Sending request for %s", self._report_description[_REGION_NAME]
        )
        document_response = self._download_document()
        excel_file_name = _extract_excel_file_name(document_response)

        country_specifics = self._find_country_specifics(excel_file_name)
        if not country_specifics:
            self._logger.warning(
                f"Country could not be determined from downloaded filename. "
                f"API response object: {self._report_description}"
            )
            self._logger.warning(
                f"Document response headers for missing-country file: "
                f"{dict(document_response.headers)}"
            )
            return

        excel_file_path, country_dir = self._download_file(
            document_response,
            excel_file_name,
            country_specifics,
            s3_destined_dir,
        )
        self._convert_and_cleanup(
            excel_file_path, country_specifics, country_dir, excel_file_name
        )

    def _is_for_current_week(self) -> bool:
        region_name = str(self._report_description[_REGION_NAME])
        selected_week = self._latest_weeks_by_region.get(region_name)
        if selected_week is None:
            self._logger.warning(
                "No selected week found for region %s",
                region_name,
            )
            return False
        if self._report_description["periodName"] != selected_week:
            self._logger.info(
                "Report for %s is not for week %s",
                self._report_description[_REGION_NAME],
                selected_week,
            )
            return False
        return True

    def _find_country_specifics(
        self, excel_file_name: str
    ) -> _CountrySpecifics | None:
        for code, specifics in _COUNTRY_SPECIFICS.items():
            if f"_{code}_" in excel_file_name:
                return specifics
        self._logger.warning(
            "File is not for an expected country: %s",
            excel_file_name,
        )
        return None

    def _download_file(
        self,
        document_response: requests.Response,
        excel_file_name: str,
        country_specifics: _CountrySpecifics,
        s3_destined_dir: pathlib.Path,
    ) -> tuple[pathlib.Path, pathlib.Path]:
        country_dir = (
            s3_destined_dir / "GFK" / _WEEKLY / country_specifics.directory
        )
        country_dir.mkdir(parents=True, exist_ok=True)
        excel_file_path = country_dir / excel_file_name
        self._logger.info("Downloading file to %s", excel_file_path)
        with open(excel_file_path, "wb") as file:
            for chunk in document_response.iter_content(chunk_size=8192):
                file.write(chunk)
        self._logger.info("Download of %s successful", excel_file_name)
        return excel_file_path, country_dir

    def _convert_and_cleanup(
        self,
        excel_file_path: pathlib.Path,
        country_specifics: _CountrySpecifics,
        country_dir: pathlib.Path,
        excel_file_name: str,
    ) -> None:
        try:
            if excel_file_path.suffix.lower() == _CSV_EXTENSION:
                _convert_csv_to_output(
                    excel_file_path,
                    country_dir,
                    excel_file_name,
                    self._logger,
                )
            else:
                _convert_brand_level_to_csv(
                    excel_file_path,
                    country_specifics,
                    country_dir,
                    excel_file_name,
                    self._logger,
                )
                _convert_sku_level_to_csv(
                    excel_file_path,
                    country_specifics,
                    country_dir,
                    excel_file_name,
                    self._logger,
                )
            excel_file_path.unlink()
            self._logger.info("Successfully converted to CSV.")
        except (
            FileNotFoundError,
            pd.errors.EmptyDataError,
            ValueError,
            OSError,
            KeyError,
            PermissionError,
        ) as error:
            self._logger.error(
                f"Failed to convert file {excel_file_name} to CSV: {error}. "
                f"Exception type: {type(error).__name__}."
            )
            # documents_in_s3 uploads every file in the directory. Thus the
            # raw file and any output of a failed workbook must not stay.
            excel_file_path.unlink(missing_ok=True)
            if excel_file_path.suffix.lower() != _CSV_EXTENSION:
                for directory, suffix in (
                    ("Brand", _BRAND_FILE_END),
                    ("Item", _ITEM_FILE_END),
                ):
                    output_path = (
                        country_dir
                        / directory
                        / _replace_extension(excel_file_name, suffix)
                    )
                    output_path.unlink(missing_ok=True)
            raise

    def _download_document(self) -> requests.Response:
        """Downloads a document for a specific report."""
        report_id = self._report_description["reportId"]
        document_id = self._report_description["currentDocumentId"]
        url_end = f"/{report_id}/{document_id}/file"
        try:
            response = self._startrack_portal.get(url_end, stream=True)
        except requests.exceptions.RequestException as error:
            self._logger.error(
                f"Failed to download report file for reportId={report_id}, "
                f"documentId={document_id}: {error}"
            )
            raise
        status_code = getattr(response, "status_code", _HTTP_OK)
        if status_code != _HTTP_OK:
            raise RuntimeError(
                f"StarTrack returned status {status_code} for "
                f"reportId={report_id}, documentId={document_id}"
            )
        return response


def _extract_excel_file_name(api_response: requests.Response) -> str:
    """Extracts the Excel file name from the API response."""
    file_name = _startrack_portal.extract_file_name(api_response)
    if file_name is None:
        raise KeyError("Content-Disposition")
    return file_name


def _convert_brand_level_to_csv(
    raw_file_path: pathlib.Path,
    country_specifics: _CountrySpecifics,
    country_dir: pathlib.Path,
    local_name: str,
    logger: dagster.DagsterLogManager,
) -> None:
    """Converts the brand-level sheet of the raw file to CSV."""
    dataframe = _read_raw_file(
        raw_file_path, country_specifics.brand_sheet_name
    )
    dataframe.columns = dataframe.columns.str.strip().str.rstrip(".")
    logger.info(
        "Raw brand columns for %s sheet %s: %s",
        local_name,
        country_specifics.brand_sheet_name,
        list(dataframe.columns),
    )
    dataframe = dataframe.rename(columns=_CSV_HEADER_TO_COLUMN)
    brand_dir = country_dir / "Brand"
    brand_dir.mkdir(parents=True, exist_ok=True)
    brand_csv_path = brand_dir / _replace_extension(
        local_name, _BRAND_FILE_END
    )
    dataframe.to_csv(
        brand_csv_path,
        index=False,
    )


def _convert_sku_level_to_csv(
    raw_file_path: pathlib.Path,
    country_specifics: _CountrySpecifics,
    country_dir: pathlib.Path,
    local_name: str,
    logger: dagster.DagsterLogManager,
) -> None:
    """Converts the SKU-level sheet of the raw file to CSV."""
    dataframe = _read_raw_file(
        raw_file_path, country_specifics.item_sheet_name
    )
    dataframe.columns = dataframe.columns.str.strip().str.rstrip(".")

    # Adds the column "Period" to the UK and DE files. This column
    # is already in the FR file.
    if country_specifics.directory != "FR":
        dataframe = _add_period_column(dataframe, local_name)

    logger.info(
        "Raw item columns for %s sheet %s: %s",
        local_name,
        country_specifics.item_sheet_name,
        list(dataframe.columns),
    )
    dataframe = dataframe.rename(columns=_CSV_HEADER_TO_COLUMN)
    item_dir = country_dir / "Item"
    item_dir.mkdir(parents=True, exist_ok=True)
    item_csv_path = (
        country_dir / "Item" / _replace_extension(local_name, _ITEM_FILE_END)
    )
    dataframe.to_csv(
        item_csv_path,
        index=False,
    )


def _convert_csv_to_output(
    csv_file_path: pathlib.Path,
    country_dir: pathlib.Path,
    local_name: str,
    logger: dagster.DagsterLogManager,
) -> None:
    """Converts a tab-delimited CSV file to the appropriate output CSV.

    The output has only the canonical columns. Raises ValueError for a bad
    file.
    """
    dataframe = _file_checks.read_report(csv_file_path.read_bytes())
    logger.info(
        "Raw flat-file columns for %s: %s",
        local_name,
        list(dataframe.columns),
    )
    is_item = _has_item_column(dataframe)
    data_key = "ITEM" if is_item else "BRAND"
    rules = _file_checks.FileRules(
        cadence="weekly",
        data_key=data_key,
        rename_map=_constants.WEEKLY_CSV_RENAME_MAP,
        canonical_columns=_constants.WEEKLY_CSV_CANONICAL_COLUMNS[data_key],
        required_columns=_constants.WEEKLY_REQUIRED_VALUE_COLUMNS[data_key],
        period=_WEEKLY_PERIOD_RULE,
        numeric_columns=_constants.WEEKLY_NUMERIC_COLUMNS,
    )
    dataframe = _file_checks.check_and_normalize(
        logger, dataframe, rules, f"Weekly file {local_name}"
    )
    if is_item:
        item_dir = country_dir / "Item"
        item_dir.mkdir(parents=True, exist_ok=True)
        output_path = item_dir / _replace_extension(local_name, _ITEM_FILE_END)
    else:
        brand_dir = country_dir / "Brand"
        brand_dir.mkdir(parents=True, exist_ok=True)
        output_path = brand_dir / _replace_extension(
            local_name, _BRAND_FILE_END
        )
    dataframe.to_csv(output_path, index=False)


def _has_item_column(dataframe: pd.DataFrame) -> bool:
    """Returns True if the DataFrame contains an item/SKU-level column."""
    lowered = {
        str(col).strip().rstrip(".").strip().lower()
        for col in dataframe.columns
    }
    return "item" in lowered


def _read_raw_file(
    raw_file_path: pathlib.Path, sheet_name: str
) -> pd.DataFrame:
    """Reads a sheet from an Excel file."""
    return pd.read_excel(
        raw_file_path,
        sheet_name=sheet_name,
        skiprows=range(0, 18),
        engine="openpyxl",
    )


def _replace_extension(file_name: str, new_suffix: str) -> str:
    """Replaces the file extension with the given suffix."""
    return pathlib.PurePath(file_name).stem + new_suffix


def _add_period_column(
    excel_df: pd.DataFrame, local_name: str
) -> pd.DataFrame:
    """Adds the column 'Period' extracted from the filename."""
    match = re.search(r"W\d{2} \d{2}", local_name)
    if not match:
        raise ValueError(f"Unable to extract week from filename: {local_name}")
    week = match.group(0)
    excel_df["Period"] = week
    return excel_df


def _get_s3_path_start() -> pathlib.Path:
    return env_id.path / "Market_Data"


def _get_current_time() -> datetime.datetime:
    """Returns the current time.

    This function exists solely to make testing easier.
    """
    return datetime.datetime.now()
