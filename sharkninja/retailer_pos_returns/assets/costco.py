"""Shared Costco parsing and asset operations."""

import csv
import enum
import io
import pathlib
from collections.abc import Iterable
from typing import Any, Final

import dagster_snowflake
import openpyxl
from dagster_aws import s3

import dagster
from sharkninja.common import sftp, utils
from sharkninja.retailer_pos_returns import _common as rpr_common
from sharkninja.retailer_pos_returns import _constants
from sharkninja.retailer_pos_returns.assets import _common

COSTCO: Final = "costco"
_FILE_NAME: Final = "_file_name"
_START_ROW_NUMBER: Final = "start_row_number"
_PAY_VENDOR: Final = "pay_vendor"
_RA_NUMBER: Final = "ra_number"
_DATE_SHIPPED: Final = "date_shipped"
_SHIPPING_LOCATION: Final = "shipping_location"
_DEDUCTION_NUMBER: Final = "deduction_number"
_NOTICE_FIELD_NAMES: Final = (
    _START_ROW_NUMBER,
    _PAY_VENDOR,
    _DEDUCTION_NUMBER,
    _RA_NUMBER,
    _DATE_SHIPPED,
    _SHIPPING_LOCATION,
    _FILE_NAME,
)
_NOTICE_START_ROW_NUMBER: Final = "notice_start_row_number"
_ITEM_ROW_NUMBER: Final = "item_row_number"
_ITEM_FIELD_NAMES: Final = (
    _NOTICE_START_ROW_NUMBER,
    _ITEM_ROW_NUMBER,
    "units_received",
    "costco_item",
    "item_description",
    "net_cost",
    "extended_cost",
    _FILE_NAME,
)
_PAY_VENDOR_SOURCE_NAME: Final = "Pay Vendor:"
_RA_NUMBER_SOURCE_NAME: Final = "RA#:"
_SHIPPING_LOCATION_SOURCE_NAME: Final = "Shipping Location:"
_SOURCE_NAME_TO_SQL_NAME: Final = {
    _PAY_VENDOR_SOURCE_NAME: _PAY_VENDOR,
    "Deduction #:": _DEDUCTION_NUMBER,
    _RA_NUMBER_SOURCE_NAME: _RA_NUMBER,
    "Date Shipped:": _DATE_SHIPPED,
    _SHIPPING_LOCATION_SOURCE_NAME: _SHIPPING_LOCATION,
}
_FIELD_NAME_IDX: Final = 3
_FIELD_VALUE_IDX: Final = 4


class _ParserState(enum.Enum):
    """Enumeration of possible parser states."""

    BEFORE_NOTICE = enum.auto()
    NOTICE_HEADER = enum.auto()
    SKIPPED_MIDDLE = enum.auto()
    ITEM_TABLE = enum.auto()


class Config(rpr_common.Config):
    """Configuration for a Costco data pipeline."""

    def __init__(self, country_code: str) -> None:
        self._country_code = country_code
        self._sftp_dir_name = f"Costco {self._country_code.upper()}"
        self.partitions_def = dagster.DynamicPartitionsDefinition(
            name=f"{_constants.DOMAIN}_{self.data_set_name_start}"
        )

    @property
    def data_set_name_start(self) -> str:
        """Returns the start of the data set name for the country's Costco data."""
        return f"{COSTCO}_{self._country_code}"


def pipe(
    context: dagster.AssetExecutionContext,
    retailer_pos_returns_sftp: sftp.Resource,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
    config: Config,
) -> None:
    """Pipes Costco data from the SFTP server to Snowflake tables."""
    download_dir: Final = _common.DOWNLOAD_DIR / config.data_set_name_start
    raw_file_path = _common.download_file(
        context, retailer_pos_returns_sftp, config.sftp_dir, download_dir
    )
    deduction_notices_csv, items_csv = _parse_file(context, raw_file_path)
    _common.copy_partition_to_snowflake(
        context,
        s3_resource,
        snowflake,
        f"{config.data_set_name_start}_deduction_notices",
        deduction_notices_csv,
    )
    _common.copy_partition_to_snowflake(
        context,
        s3_resource,
        snowflake,
        f"{config.data_set_name_start}_items",
        items_csv,
    )


def _parse_file(
    context: dagster.AssetExecutionContext, raw_file_path: pathlib.Path
) -> tuple[io.BytesIO, io.BytesIO]:
    """Parses a Costco file into compressed notice and item CSV streams."""
    context.log.info("Parsing file: `%s`", raw_file_path)
    notice_text_stream = io.StringIO()
    item_text_stream = io.StringIO()
    if raw_file_path.suffix == ".csv":
        with raw_file_path.open(encoding="utf-8", newline="") as stream:
            source_rows = csv.reader(stream)
            _walk_thru_rows(
                context, source_rows, notice_text_stream, item_text_stream
            )
    else:
        with raw_file_path.open("rb") as source_stream:
            workbook = openpyxl.load_workbook(
                source_stream, read_only=True, data_only=True
            )
            sheet = workbook.worksheets[0]
            sheet.reset_dimensions()
            source_rows = sheet.iter_rows(values_only=True)
            _walk_thru_rows(
                context, source_rows, notice_text_stream, item_text_stream
            )
    context.log.info("Done parsing file: `%s`", raw_file_path)
    return utils.convert_to_byte_stream(
        notice_text_stream
    ), utils.convert_to_byte_stream(item_text_stream)


def _walk_thru_rows(
    context: dagster.AssetExecutionContext,
    source_rows: Iterable[Iterable[Any]],
    notice_text_stream: io.StringIO,
    item_text_stream: io.StringIO,
) -> None:
    header_parser = _HeaderParser(context, notice_text_stream)
    item_writer = csv.DictWriter(item_text_stream, _ITEM_FIELD_NAMES)
    item_writer.writeheader()
    state = _ParserState.BEFORE_NOTICE
    item_row_number = 1
    for row_number, raw_source_row in enumerate(source_rows, start=1):
        source_row = _refine_row(raw_source_row)
        state = _advance_state(context.log, source_row, row_number, state)
        if not source_row:
            continue
        if state == _ParserState.NOTICE_HEADER:
            header_parser.parse_row(row_number, source_row)
        elif state == _ParserState.SKIPPED_MIDDLE:
            if source_row[0] == "Units Received":
                state = _ParserState.ITEM_TABLE
                item_row_number = 1
        elif state == _ParserState.ITEM_TABLE:
            item_row = {
                _FILE_NAME: context.partition_key,
                _NOTICE_START_ROW_NUMBER: header_parser.start_row_number,
                _ITEM_ROW_NUMBER: item_row_number,
            }
            item_row.update(
                {
                    _ITEM_FIELD_NAMES[index]: value
                    for index, value in enumerate(source_row, start=2)
                }
            )
            item_writer.writerow(item_row)
            item_row_number += 1


def _refine_row(raw_row: Iterable[Any]) -> tuple[str, ...]:
    """Convert all values to strings and trim empty values from the end."""
    row = tuple(_to_str(value) for value in raw_row)
    while row and not row[-1]:
        row = row[:-1]
    return row


def _advance_state(
    logger: dagster.DagsterLogManager,
    row: tuple[str, ...],
    row_number: int,
    state: _ParserState,
) -> _ParserState:
    """Update parser state based on the current row."""
    if not row:
        if state == _ParserState.NOTICE_HEADER:
            return _ParserState.SKIPPED_MIDDLE
        if state == _ParserState.ITEM_TABLE:
            return _ParserState.BEFORE_NOTICE
        if state not in (
            _ParserState.BEFORE_NOTICE,
            _ParserState.SKIPPED_MIDDLE,
        ):
            logger.warning(
                f"Unexpected empty row at row {row_number} "
                f"with parser state {state}"
            )
        return state
    if (
        state not in (_ParserState.ITEM_TABLE, _ParserState.SKIPPED_MIDDLE)
        and len(row) > _FIELD_NAME_IDX
    ):
        return _ParserState.NOTICE_HEADER
    return state


def _to_str(value: object) -> str:
    """Return stripped cell text, treating None as an empty string."""
    return "" if value is None else str(value).strip()


class _HeaderParser:
    def __init__(
        self,
        context: dagster.AssetExecutionContext,
        text_stream: io.StringIO,
    ) -> None:
        self._context = context
        self._writer = csv.DictWriter(text_stream, _NOTICE_FIELD_NAMES)
        self._writer.writeheader()
        self._row: dict[str, Any] = {}
        self._start_row_number: int | None = None

    def parse_row(self, row_number: int, row: tuple[str, ...]) -> None:
        """Parse a single row of the header section."""
        field_name = row[_FIELD_NAME_IDX]
        if field_name == _PAY_VENDOR_SOURCE_NAME:
            self._row[_FILE_NAME] = self._context.partition_key
            self._start_row_number = row_number
            self._row[_START_ROW_NUMBER] = self._start_row_number
        sql_name = _SOURCE_NAME_TO_SQL_NAME[field_name]
        try:
            self._row[sql_name] = row[_FIELD_VALUE_IDX]
        except IndexError:
            if field_name != _RA_NUMBER_SOURCE_NAME:
                self._context.log.warning(
                    "Missing value for field `%s` at row `%d`",
                    field_name,
                    row_number,
                )
        if field_name == _SHIPPING_LOCATION_SOURCE_NAME:
            self._writer.writerow(self._row)
            self._row = {}

    @property
    def start_row_number(self) -> int | None:
        """Return the row number where the deduction notice starts."""
        return self._start_row_number
