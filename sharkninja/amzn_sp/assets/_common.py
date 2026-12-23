"""In this module are entities shared across this package."""

import csv
import dataclasses
import datetime
import io
import logging
import pathlib
import time
import types
from collections.abc import Mapping
from typing import Any, Final, cast

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.amzn_sp import _account_info, _constants, _reports_api, _sp_api
from sharkninja.common import division
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import timestamp_utils, utils

_PARTITIONS_DEF: Final = "partitions_def"
_BACKFILL_POLICY: Final = "backfill_policy"
_DAILY_PARTITIONS_DEF: Final = dagster.MultiPartitionsDefinition(
    {
        _constants.DATE: dagster.DailyPartitionsDefinition(
            start_date="2022-06-01"
        ),
        _constants.ACCOUNT: dagster.StaticPartitionsDefinition(
            [
                utils.to_snake_case(account.name)
                for account in _account_info.ACCOUNTS
            ]
        ),
    }
)
DAILY_ASSET_ATTRIBUTES: Final = cast(
    Mapping,
    types.MappingProxyType(
        {
            _PARTITIONS_DEF: _DAILY_PARTITIONS_DEF,
            # The maximum number of days that can be collected at once is 15
            # <https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#vendor-inventory-report;
            # https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#vendor-sales-report>.
            _BACKFILL_POLICY: dagster.BackfillPolicy.multi_run(
                max_partitions_per_run=15
            ),
        }
    ),
)
HOURLY_PARTITIONS_DEF: Final = dagster.HourlyPartitionsDefinition(
    start_date="2025-06-01-00:00",
)
HOURLY_ASSET_ATTRIBUTES: Final = cast(
    Mapping,
    types.MappingProxyType(
        {
            # The maximum number of days that can be collected at once is 7
            # <https://developer-docs.amazon.com/sp-api/docs/report-type-values-analytics#vendor-retail-analytics-reports>.
            _PARTITIONS_DEF: HOURLY_PARTITIONS_DEF,
            _BACKFILL_POLICY: dagster.BackfillPolicy.multi_run(
                max_partitions_per_run=7 * 24  # 7 days * 24 hours
            ),
        }
    ),
)

START_DATE: Final = "startDate"
END_DATE: Final = "endDate"
_BOUNDARY_DATE_KEYS: Final = (START_DATE, END_DATE)
AMOUNT: Final = "amount"
CURRENCY_CODE_CAMEL_CASE: Final = "currencyCode"
CURRENCY_CODE_SNAKE_CASE: Final = utils.to_snake_case(CURRENCY_CODE_CAMEL_CASE)
REGION: Final = "region"
COUNTRY: Final = "country"
MARKETPLACE_ID: Final = "marketplace_id"
DISTRIBUTOR_VIEW: Final = utils.to_snake_case(_reports_api.DISTRIBUTOR_VIEW)
ASIN: Final = "asin"
_DAILY_STRAIGHT_COPY_FIELD_NAMES: Final = (
    REGION,
    COUNTRY,
    MARKETPLACE_ID,
    _constants.ACCOUNT,
    DISTRIBUTOR_VIEW,
    ASIN,
)
_HOURLY_STRAIGHT_COPY_FIELD_NAMES: Final = (
    REGION,
    COUNTRY,
    MARKETPLACE_ID,
    _constants.ACCOUNT,
    ASIN,
)
_START_TIME: Final = "startTime"
_HOURLY_TIME_FIELD_NAMES: Final = (
    _START_TIME,
    "endTime",
)
_RETRY_LIMIT: Final = 3
_HOUR_IN_SECONDS: Final = 60**2
_48_HOURS_IN_SECONDS: Final = 48 * _HOUR_IN_SECONDS
_2_HOURS_IN_SECONDS: Final = 2 * _HOUR_IN_SECONDS
_DELIMITER: Final = "|"
_DATE_INDEX: Final = 1


@dataclasses.dataclass(frozen=True, kw_only=True)
class DailyPartitionDef(division.PartitionDef):
    """A partition definition for daily assets."""

    date: datetime.date
    account_name: str

    def __post_init__(self) -> None:
        date_dirs = self.date.strftime("%Y/%m/%d")
        date_path = pathlib.Path(date_dirs)
        hyphenated = self.account_name.replace("_", "-")
        with_account_name = date_path / hyphenated
        path_tail = with_account_name.with_suffix(self.extension)
        path = self.data_set_def.path / path_tail
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "path_relative_to_data_set", path_tail)


@dataclasses.dataclass(frozen=True, kw_only=True)
class DailyUploadSpec:
    """Upload configuration for daily S3 assets."""

    report_type: _reports_api.ReportType
    document_key: str
    scalar_field_names: tuple[str, ...]
    dict_field_names: tuple[str, ...]


def define_data_set(data_set_name: str) -> division.PartitionedDataSetDef:
    """Defines a data set within the domain "zoom"."""
    return division.PartitionedDataSetDef(_constants.AMZN_SP, data_set_name)


def fetch_daily_records(
    context: dagster.AssetExecutionContext,
    report_type: _reports_api.ReportType,
    document_key: str,
) -> dict[str, list[dict[str, Any]]]:
    """Retrieves ASIN-level daily sales or inventory records from the API."""
    records: dict[str, list[dict[str, Any]]] = {}
    date_range = extract_date_range(context)
    for date in date_range.dates:
        records[date] = []
    account = extract_account(context)
    for distributor_view in _sp_api.DistributorView:
        context.log.info(f"Distributor view: {distributor_view}")
        document_contents = _repeatedly_try_report_generation(
            context,
            "create_daily_report",
            (date_range, report_type, distributor_view),
        )
        document_records = document_contents[document_key]
        log_record_count(context, document_records)
        for record in document_records:
            enrich_record_with_account_info(record, account)
            record[DISTRIBUTOR_VIEW] = distributor_view
            records[record[START_DATE]].append(record)
    return records


def upload_daily_records_to_s3(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    data_set_def: division.PartitionedDataSetDef,
    upload_spec: DailyUploadSpec,
) -> None:
    """Uploads daily report records to S3 as compressed CSV files."""

    json_records = fetch_daily_records(
        context, upload_spec.report_type, upload_spec.document_key
    )
    account_name = extract_snake_case_account_name(context)
    date_range = extract_date_range(context)
    for date in date_range.dates:
        compressed_csv = json_to_csv(
            context.log,
            json_records[date],
            upload_spec.scalar_field_names,
            upload_spec.dict_field_names,
        )
        upload_to_s3(
            s3_resource, data_set_def, account_name, date, compressed_csv
        )


def _build_header(
    scalar_field_names: tuple[str, ...],
    dict_field_names: tuple[str, ...],
    straight_copy_field_names: tuple[str, ...],
) -> tuple[str, ...]:
    """Returns the CSV header."""
    return (
        (_constants.DATE,)
        + straight_copy_field_names
        + tuple(utils.to_snake_case(name) for name in scalar_field_names)
        + tuple(utils.to_snake_case(name) for name in dict_field_names)
        + (CURRENCY_CODE_SNAKE_CASE,)
    )


def _convert_record(
    logger: logging.Logger,
    raw_record: dict[str, Any],
    scalar_field_names: tuple[str, ...],
    dict_field_names: tuple[str, ...],
    straight_copy_field_names: tuple[str, ...],
) -> dict[str, Any]:
    """Converts a JSON record to a CSV row."""
    record: dict[str, Any] = {}
    record[_constants.DATE] = raw_record[START_DATE]
    assert raw_record[END_DATE] == raw_record[START_DATE]
    for document_field_name in straight_copy_field_names:
        record[document_field_name] = raw_record[document_field_name]
    for scalar_field_name in scalar_field_names:
        snake_case_name = utils.to_snake_case(scalar_field_name)
        record[snake_case_name] = raw_record.get(scalar_field_name)
    for dict_field_name in dict_field_names:
        field = raw_record.get(dict_field_name)
        if field:
            snake_case_name = utils.to_snake_case(dict_field_name)
            record[snake_case_name] = field[AMOUNT]
            if CURRENCY_CODE_SNAKE_CASE in record:
                assert (
                    field[CURRENCY_CODE_CAMEL_CASE]
                    == record[CURRENCY_CODE_SNAKE_CASE]
                )
            else:
                record[CURRENCY_CODE_SNAKE_CASE] = field[
                    CURRENCY_CODE_CAMEL_CASE
                ]
            if len(field) > 2:
                logger.warning(
                    f"Unexpected keys in field {dict_field_name}: "
                    f"{set(field) - {CURRENCY_CODE_CAMEL_CASE, AMOUNT}}."
                )
    for key in raw_record:
        if (
            key
            not in _BOUNDARY_DATE_KEYS
            + straight_copy_field_names
            + scalar_field_names
            + dict_field_names
        ):
            logger.warning(f"Unexpected key in record: {key}.")
    return record


def json_to_csv(
    logger: logging.Logger,
    json_records: list[dict[str, Any]],
    scalar_field_names: tuple[str, ...],
    dict_field_names: tuple[str, ...],
    straight_copy_field_names: tuple[
        str, ...
    ] = _DAILY_STRAIGHT_COPY_FIELD_NAMES,
) -> io.BytesIO:
    """Converts JSON records to a compressed CSV byte stream."""
    header = _build_header(
        scalar_field_names, dict_field_names, straight_copy_field_names
    )
    text_stream = io.StringIO()
    writer = csv.DictWriter(text_stream, header)
    writer.writeheader()
    for raw_record in json_records:
        csv_record = _convert_record(
            logger,
            raw_record,
            scalar_field_names,
            dict_field_names,
            straight_copy_field_names,
        )
        writer.writerow(csv_record)
    return utils.convert_to_byte_stream(text_stream)


def fetch_traffic_records(
    context: dagster.AssetExecutionContext,
) -> dict[str, list[dict[str, Any]]]:
    """Retrieves daily traffic records from the API."""
    records: dict[str, list[dict[str, Any]]] = {}
    date_range = extract_date_range(context)
    for date in date_range.dates:
        records[date] = []
    document_contents = _repeatedly_try_report_generation(
        context,
        "create_daily_traffic_report",
        (date_range,),
    )
    document_records = document_contents["trafficByAsin"]
    log_record_count(context, document_records)
    account = extract_account(context)
    for record in document_records:
        enrich_record_with_account_info(record, account)
        records[record[START_DATE]].append(record)
    return records


def fetch_hourly_records(
    context: dagster.AssetExecutionContext,
    report_type: _reports_api.ReportType,
) -> dict[str, list[dict[str, Any]]]:
    """Retrieves ASIN-level hourly records from the API."""
    records: dict[str, list[dict[str, Any]]] = {
        pk: [] for pk in context.partition_keys
    }
    for account in _account_info.ACCOUNTS:
        context.log.info(f"Account: {account.name}")
        client = _reports_api.Client(context.log, account)
        retries = 0
        while True:
            report_id = client.create_hourly_report(
                context.partition_key_range,
                report_type,
            )
            document_id = client.get_report_document_id(report_id)
            try:
                document_contents = client.get_document_contents(document_id)
                break
            except _sp_api.DocumentRetrievalError as error:
                if retries > _RETRY_LIMIT:
                    raise RuntimeError(
                        "Failed to retrieve the report document after several retries."
                    ) from error
                context.log.warning(
                    f"Error extracting document contents for report ID {report_id}: {error}"
                )
                retries += 1
        if report_type == _reports_api.ReportType.SALES_HOURLY:
            currency_code = document_contents["reportSpecification"][
                _reports_api.REPORT_OPTIONS
            ][CURRENCY_CODE_CAMEL_CASE]
        else:
            currency_code = None
        document_records = document_contents["reportData"]
        log_record_count(context, document_records)
        for record in document_records:
            enrich_record_with_account_info(record, account)
            if currency_code:
                record[CURRENCY_CODE_SNAKE_CASE] = currency_code
            partition_key = (
                timestamp_utils.zulu_timestamp_to_hourly_partition_key(
                    record[_START_TIME]
                )
            )
            records[partition_key].append(record)
    return records


def json_to_csv_hourly(
    logger: logging.Logger,
    json_records: list[dict[str, Any]],
    scalar_field_names: tuple[str, ...],
) -> io.BytesIO:
    """Converts hourly JSON records to a compressed CSV byte stream."""
    if not json_records:
        return io.BytesIO()

    if CURRENCY_CODE_SNAKE_CASE in json_records[0]:
        straight_copy_field_names: tuple[str, ...] = (
            _HOURLY_STRAIGHT_COPY_FIELD_NAMES + (CURRENCY_CODE_SNAKE_CASE,)
        )
    else:
        straight_copy_field_names = _HOURLY_STRAIGHT_COPY_FIELD_NAMES
    camel_case_field_names = _HOURLY_TIME_FIELD_NAMES + scalar_field_names
    header = straight_copy_field_names + tuple(
        utils.to_snake_case(name) for name in camel_case_field_names
    )
    text_stream = io.StringIO()
    writer = csv.DictWriter(text_stream, header)
    writer.writeheader()
    for raw_record in json_records:
        record: dict[str, Any] = {}
        for document_field_name in straight_copy_field_names:
            record[document_field_name] = raw_record[document_field_name]
        for camel_case_field_name in camel_case_field_names:
            snake_case_name = utils.to_snake_case(camel_case_field_name)
            record[snake_case_name] = raw_record[camel_case_field_name]
        for key in raw_record:
            if key not in straight_copy_field_names + camel_case_field_names:
                logger.warning(f"Unexpected key in record: {key}.")
        writer.writerow(record)
    return utils.convert_to_byte_stream(text_stream)


def extract_account(
    context: dagster.AssetExecutionContext,
) -> _account_info.Account:
    """Extracts the account from an execution context."""
    name = extract_snake_case_account_name(context)
    return _account_info.get_account_by_snake_case_name(name)


def extract_snake_case_account_name(
    context: dagster.AssetExecutionContext,
) -> str:
    """Extracts the snake-case account name from an execution context."""
    account_snake_case_names = [
        pk.keys_by_dimension[_constants.ACCOUNT]
        for pk in context.partition_keys
    ]
    if len(set(account_snake_case_names)) != 1:
        # We deliberately support only one account per job run.
        raise ValueError("All partition keys must have the same account.")
    return account_snake_case_names[0]


def extract_date_range(
    context: dagster.AssetExecutionContext,
) -> timestamp_utils.DateRange:
    """Extracts a DateRange from an execution context."""
    try:
        start_date_str = _extract_partition_range_boundary(context, "start")
        end_date_str = _extract_partition_range_boundary(context, "end")
    except KeyError as error:
        context.log.debug(
            "Failed to extract date range from run tags: %s",
            error,
        )
        context.log.debug("Falling back to plain partition key extraction.")
        assert isinstance(context.partition_key, dagster.MultiPartitionKey)
        start_date_str = context.partition_key.keys_by_dimension[
            _constants.DATE
        ]
        end_date_str = start_date_str
    context.log.debug(
        "Extracted date range: start='%s', end='%s'.",
        start_date_str,
        end_date_str,
    )
    return timestamp_utils.DateRange(start_date_str, end_date_str)


def upload_to_s3(
    s3_resource: s3.S3Resource,
    data_set_def: division.PartitionedDataSetDef,
    snake_case_account_name: str,
    date_str: str,
    file_like_object: io.BytesIO,
) -> None:
    """Uploads a day-account partition to an S3 bucket."""
    partition_def = DailyPartitionDef(
        data_set_def=data_set_def,
        date=datetime.date.fromisoformat(date_str),
        account_name=snake_case_account_name,
    )
    utils.upload_to_s3(s3_resource, partition_def, file_like_object)


def merge_partitions_into_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake_resource: dagster_snowflake.SnowflakeResource,
    data_set_def: division.PartitionedDataSetDef,
) -> None:
    """Merges partitions from an S3 bucket into a Snowflake table."""
    account_name = extract_snake_case_account_name(context)
    date_range = extract_date_range(context)
    partition_defs = []
    for date in date_range.dates:
        partition_def = DailyPartitionDef(
            data_set_def=data_set_def,
            date=datetime.date.fromisoformat(date),
            account_name=account_name,
        )
        partition_defs.append(partition_def)
    with snowflake_resource.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, data_set_def, connection
        )
        snowflake_client.create_table_declare_schema()
        snowflake_client.merge_partitions_into_table(
            partition_defs, account_name
        )


def enrich_record_with_account_info(
    record: dict[str, Any],
    account: _account_info.Account,
) -> None:
    """Enriches a record with account information."""
    record[REGION] = account.marketplace.region.value
    record[COUNTRY] = account.marketplace.code
    record[MARKETPLACE_ID] = account.marketplace.marketplace_id
    record[_constants.ACCOUNT] = account.name


def log_record_count(
    context: dagster.AssetExecutionContext,
    records: list,
) -> None:
    """Logs the number of records fetched."""
    context.log.info(f"Fetched {len(records):,} records")


def _repeatedly_try_report_generation(
    context: dagster.AssetExecutionContext,
    method_name: str,
    method_args: tuple[Any, ...],
) -> dict[str, Any]:
    """Retries a report generation method several times."""
    account = extract_account(context)
    context.log.info(f"Account: {account.name}")
    context.log.debug(
        f"Invoking method {_reports_api.Client.__name__}.{method_name} "
        f"with arguments {method_args}."
    )
    total_wait_seconds = 0
    while True:
        client = _reports_api.Client(context.log, account)
        create_report_method = getattr(client, method_name)
        report_id = create_report_method(*method_args)
        document_id = client.get_report_document_id(report_id)
        try:
            document_contents = client.get_document_contents(document_id)
            break
        except _sp_api.NotYetAvailableError as error:
            if total_wait_seconds > _48_HOURS_IN_SECONDS:
                raise RuntimeError(
                    "Report document not available after 48 hours of retrying"
                ) from error
            context.log.warning(
                f"Report document not yet available for report ID {report_id}: {error}. "
                f"Waiting 2 hours before retrying."
            )
            time.sleep(_2_HOURS_IN_SECONDS)
            total_wait_seconds += _2_HOURS_IN_SECONDS
    return document_contents


def _extract_partition_range_boundary(
    context: dagster.AssetExecutionContext, boundary_name: str
) -> str:
    multi_partition_key_str = context.run_tags[
        f"dagster/asset_partition_range_{boundary_name}"
    ]
    pieces = multi_partition_key_str.split(_DELIMITER)
    # It is assumed that the date is always the second piece.
    return pieces[_DATE_INDEX]
