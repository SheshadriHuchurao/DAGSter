"""This module contains daily ZIP-Code-level sales Dagster assets."""

import csv
import io
import json
import logging
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.amzn_sp import _account_info, _constants, _data_kiosk, _sp_api
from sharkninja.amzn_sp.assets import _common
from sharkninja.common import constants, timestamp_utils, utils

DATA_SET_DEF: Final = _common.define_data_set("sales_by_zip")
_METRICS: Final = "metrics"
_SHIP_TO_ZIP_CODE_CAMEL_CASE: Final = "shipToZipCode"
_SHIP_TO_ZIP_CODE_SNAKE_CASE: Final = "ship_to_zip_code"
_MISSING: Final = "missing"
_FIELD_NAMES: Final = (
    "date",
    _common.REGION,
    _common.COUNTRY,
    _common.MARKETPLACE_ID,
    _constants.ACCOUNT,
    _common.DISTRIBUTOR_VIEW,
    _common.ASIN,
    _SHIP_TO_ZIP_CODE_SNAKE_CASE,
    "shipped_units",
    "shipped_cogs",
    "shipped_revenue",
    _common.CURRENCY_CODE_SNAKE_CASE,
)


class AsinMissingError(Exception):
    """Error raised when an ASIN is missing from a record."""


@dagster.asset(compute_kind=constants.S3, **_common.DAILY_ASSET_ATTRIBUTES)
def sales_by_zip_s3(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """ZIP-Code-level sales data in a compressed CSV format in an S3 bucket."""
    records = _fetch_records(context)
    date_range = _common.extract_date_range(context)
    account_name = _common.extract_snake_case_account_name(context)
    for date in date_range.dates:
        compressed_csv = _to_csv(records[date])
        _common.upload_to_s3(
            s3_resource,
            DATA_SET_DEF,
            account_name,
            date,
            compressed_csv,
        )


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[sales_by_zip_s3],
    **_common.DAILY_ASSET_ATTRIBUTES,
)
def sales_by_zip_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """ZIP-Code-level sales data in a Snowflake table."""
    _common.merge_partitions_into_table(
        context, s3_resource, snowflake, DATA_SET_DEF
    )


def _fetch_records(
    context: dagster.AssetExecutionContext,
) -> dict[str, list[dict[str, Any]]]:
    records: dict[str, list[dict[str, Any]]] = {}
    date_range = _common.extract_date_range(context)
    _initialize_records(date_range, records)
    account = _common.extract_account(context)
    for distributor_view in _sp_api.DistributorView:
        context.log.info(f"Distributor view: {distributor_view}")
        try:
            document_contents = _get_document_contents(
                context.log, account, date_range, distributor_view
            )
        except _sp_api.NotYetAvailableError as error:
            context.log.warning(error)
            # Wipe the records, so records for one distributor view are not
            # loaded into the Snowflake table.
            _initialize_records(date_range, records)
            break
        lines = document_contents.strip().split("\n")
        for line in lines:
            loaded_json = json.loads(line)
            try:
                metrics_list = loaded_json[_METRICS]
            except TypeError:
                context.log.error(document_contents)
                raise
            context.log.info(f"Date: {loaded_json[_common.START_DATE]}")
            _common.log_record_count(context, metrics_list)
            if (
                loaded_json[_common.START_DATE]
                != loaded_json[_common.END_DATE]
            ):
                raise ValueError(
                    f"Expected {_common.START_DATE} to equal {_common.END_DATE}"
                )
            if (
                loaded_json["marketplaceId"]
                != account.marketplace.marketplace_id
            ):
                raise ValueError(
                    "Expected marketplaceId to equal "
                    f"{account.marketplace.marketplace_id}"
                )
            for raw_record in metrics_list:
                row = {}
                row["date"] = loaded_json[_common.START_DATE]
                row[_common.CURRENCY_CODE_SNAKE_CASE] = (
                    account.marketplace.currency_code
                )
                _common.enrich_record_with_account_info(row, account)
                try:
                    _extract_from_raw_record(raw_record, row)
                except AsinMissingError as error:
                    if len(metrics_list) != 1:
                        # When there are no valid records for a day, the ASIN is
                        # missing from the single record.
                        raise RuntimeError(
                            "Unexpected number of records: "
                            "expected 1 when ASIN is missing, "
                            f"got {len(metrics_list)}"
                        ) from error
                    context.log.warning(error)
                    continue
                row[_common.DISTRIBUTOR_VIEW] = distributor_view
                records[loaded_json[_common.START_DATE]].append(row)
    context.add_output_metadata(
        {"total_record_count": sum(len(v) for v in records.values())}
    )
    return records


def _initialize_records(
    date_range: timestamp_utils.DateRange,
    records: dict[str, list[dict[str, Any]]],
) -> None:
    for date in date_range.dates:
        records[date] = []


def _get_document_contents(
    logger: logging.Logger,
    account: _account_info.Account,
    date_range: timestamp_utils.DateRange,
    distributor_view: _sp_api.DistributorView,
) -> str:
    data_kiosk_client = _data_kiosk.Client(logger, account)
    query_id = data_kiosk_client.create_query(date_range, distributor_view)
    document_id = data_kiosk_client.get_document_id(query_id)
    return data_kiosk_client.get_document_contents(document_id)


def _extract_from_raw_record(
    raw_record: dict[str, Any], row: dict[str, Any]
) -> None:
    """Extracts fields from a raw record into a row dictionary.

    Raises:
        AsinMissingError: If the ASIN is missing from the raw record.
    """
    group_by_key = raw_record["groupByKey"]
    if (asin := group_by_key[_common.ASIN]) is None:
        raise AsinMissingError("ASIN is missing from a record.")
    row[_common.ASIN] = asin
    if (
        group_by_key[_SHIP_TO_ZIP_CODE_CAMEL_CASE] is None
        or group_by_key[_SHIP_TO_ZIP_CODE_CAMEL_CASE].strip() == ""
    ):
        # Missing ZIP Codes are replaced, so the table can have a primary key.
        row[_SHIP_TO_ZIP_CODE_SNAKE_CASE] = _MISSING
    else:
        if group_by_key[_SHIP_TO_ZIP_CODE_CAMEL_CASE] == _MISSING:
            raise ValueError(f'A ZIP Code from Amazon is "{_MISSING}".')
        row[_SHIP_TO_ZIP_CODE_SNAKE_CASE] = group_by_key[
            _SHIP_TO_ZIP_CODE_CAMEL_CASE
        ]
    record_metrics = raw_record[_METRICS]
    shipped_units_with_revenue = record_metrics["shippedOrders"][
        "shippedUnitsWithRevenue"
    ]
    row["shipped_units"] = shipped_units_with_revenue["units"]
    shipped_units_with_revenue_value = shipped_units_with_revenue["value"]
    row["shipped_revenue"] = shipped_units_with_revenue_value[_common.AMOUNT]
    if (
        shipped_units_with_revenue_value[_common.CURRENCY_CODE_CAMEL_CASE]
        != row[_common.CURRENCY_CODE_SNAKE_CASE]
    ):
        raise ValueError("Incorrect currency code for shipped revenue")
    shipped_cogs = record_metrics["costs"]["shippedCogs"]
    row["shipped_cogs"] = shipped_cogs[_common.AMOUNT]
    if (
        shipped_cogs[_common.CURRENCY_CODE_CAMEL_CASE]
        != row[_common.CURRENCY_CODE_SNAKE_CASE]
    ):
        raise ValueError("Incorrect currency code for shipped COGS")


def _to_csv(rows: list[dict[str, Any]]) -> io.BytesIO:
    text_stream = io.StringIO()
    writer = csv.DictWriter(text_stream, fieldnames=_FIELD_NAMES)
    writer.writeheader()
    writer.writerows(rows)
    return utils.convert_to_byte_stream(text_stream)
