"""In this module are unit tests for daily and hourly Amazon SP-API assets."""

import types
from unittest import mock

import pytest

import dagster
from sharkninja.amzn_sp import _constants, _reports_api
from sharkninja.amzn_sp.assets import (
    _common,
    inventory_by_asin_daily,
    inventory_by_asin_hourly,
    sales_by_asin_daily,
    sales_by_asin_hourly,
    traffic_by_asin_daily,
    traffic_by_asin_hourly,
)
from sharkninja.common import partition_utils, timestamp_utils

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@pytest.mark.parametrize(
    "module,asset_name,upload_spec",
    [
        (
            inventory_by_asin_daily,
            "inventory_by_asin_daily_s3",
            inventory_by_asin_daily._INVENTORY_UPLOAD_SPEC,
        ),
        (
            sales_by_asin_daily,
            "sales_by_asin_daily_s3",
            sales_by_asin_daily._SALES_UPLOAD_SPEC,
        ),
    ],
)
def test_daily_s3_assets(
    monkeypatch: pytest.MonkeyPatch,
    module: types.ModuleType,
    asset_name: str,
    upload_spec: _common.DailyUploadSpec,
) -> None:
    """Tests daily S3 assets."""
    context = dagster.build_asset_context(
        partition_key=dagster.MultiPartitionKey(
            {_constants.ACCOUNT: "us", _constants.DATE: "2024-06-01"}
        )
    )
    s3_resource = mock.Mock()

    upload_mock = mock.Mock()
    monkeypatch.setattr(_common, "upload_daily_records_to_s3", upload_mock)

    getattr(module, asset_name)(context, s3_resource)

    upload_mock.assert_called_once_with(
        context, s3_resource, module._DATA_SET_DEF, upload_spec
    )


def test_traffic_daily_s3_asset(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the traffic daily S3 asset."""
    context = dagster.build_asset_context(
        partition_key=dagster.MultiPartitionKey(
            {_constants.ACCOUNT: "us", _constants.DATE: "2024-06-01"}
        )
    )
    s3_resource = mock.Mock()

    date_range = timestamp_utils.DateRange("2024-06-01", "2024-06-01")

    json_records = {"2024-06-01": ["record"]}
    mock_csv = mock.Mock()

    fetch_records_mock = mock.Mock(return_value=json_records)
    extract_account_name_mock = mock.Mock(return_value="us")
    extract_date_range_mock = mock.Mock(return_value=date_range)
    json_to_csv_mock = mock.Mock(return_value=mock_csv)

    monkeypatch.setattr(_common, "fetch_traffic_records", fetch_records_mock)
    monkeypatch.setattr(
        _common, "extract_snake_case_account_name", extract_account_name_mock
    )
    monkeypatch.setattr(_common, "extract_date_range", extract_date_range_mock)
    monkeypatch.setattr(_common, "json_to_csv", json_to_csv_mock)
    upload_mock = mock.Mock()
    monkeypatch.setattr(_common, "upload_to_s3", upload_mock)

    traffic_by_asin_daily.traffic_by_asin_daily_s3(context, s3_resource)

    fetch_records_mock.assert_called_once_with(context)
    extract_account_name_mock.assert_called_once_with(context)
    extract_date_range_mock.assert_called_once_with(context)
    json_to_csv_mock.assert_called_once_with(
        context.log,
        json_records["2024-06-01"],
        ("glanceViews",),
        (),
        straight_copy_field_names=traffic_by_asin_daily._DAILY_STRAIGHT_COPY_FIELD_NAMES,
    )
    upload_mock.assert_called_once_with(
        s3_resource,
        traffic_by_asin_daily._DATA_SET_DEF,
        "us",
        "2024-06-01",
        mock_csv,
    )


@pytest.mark.parametrize(
    "module,asset_name",
    [
        (
            inventory_by_asin_daily,
            "inventory_by_asin_daily_table",
        ),
        (
            sales_by_asin_daily,
            "sales_by_asin_daily_table",
        ),
        (
            traffic_by_asin_daily,
            "traffic_by_asin_daily_table",
        ),
    ],
)
def test_daily_table_assets(
    monkeypatch: pytest.MonkeyPatch,
    module: types.ModuleType,
    asset_name: str,
) -> None:
    """Tests daily table assets."""
    context = dagster.build_asset_context(
        partition_key=dagster.MultiPartitionKey(
            {_constants.ACCOUNT: "us", _constants.DATE: "2024-06-01"}
        )
    )
    s3_resource = mock.Mock()
    snowflake = mock.Mock()
    merge_mock = mock.Mock()
    monkeypatch.setattr(_common, "merge_partitions_into_table", merge_mock)
    asset = getattr(module, asset_name)
    asset(context, s3_resource, snowflake)
    merge_mock.assert_called_with(
        context, s3_resource, snowflake, module._DATA_SET_DEF
    )


@pytest.mark.parametrize(
    "module,asset_name,report_type",
    [
        (
            sales_by_asin_hourly,
            "sales_by_asin_hourly_s3",
            _reports_api.ReportType.SALES_HOURLY,
        ),
        (
            inventory_by_asin_hourly,
            "inventory_by_asin_hourly_s3",
            _reports_api.ReportType.INVENTORY_HOURLY,
        ),
        (
            traffic_by_asin_hourly,
            "traffic_by_asin_hourly_s3",
            _reports_api.ReportType.TRAFFIC_HOURLY,
        ),
    ],
)
def test_hourly_s3_assets(
    monkeypatch: pytest.MonkeyPatch,
    module: types.ModuleType,
    asset_name: str,
    report_type: _reports_api.ReportType,
) -> None:
    """Tests hourly S3 assets."""
    partition_key = "2025-06-24-07:00"
    context = dagster.build_asset_context(partition_key=partition_key)
    s3_resource = mock.Mock()

    fetch_mock = mock.Mock(return_value={partition_key: ["record"]})
    monkeypatch.setattr(_common, "fetch_hourly_records", fetch_mock)
    csv_stream = mock.Mock()
    monkeypatch.setattr(
        _common, "json_to_csv_hourly", mock.Mock(return_value=csv_stream)
    )
    upload_mock = mock.Mock()
    monkeypatch.setattr(partition_utils, "upload_to_s3", upload_mock)

    getattr(module, asset_name)(context, s3_resource)

    fetch_mock.assert_called_once_with(context, report_type)
    upload_mock.assert_called_once_with(
        partition_key,
        s3_resource,
        module._DATA_SET_DEF,
        csv_stream,
    )


@pytest.mark.parametrize(
    "module,asset_name",
    [
        (
            sales_by_asin_hourly,
            "sales_by_asin_hourly_table",
        ),
        (
            inventory_by_asin_hourly,
            "inventory_by_asin_hourly_table",
        ),
        (
            traffic_by_asin_hourly,
            "traffic_by_asin_hourly_table",
        ),
    ],
)
def test_hourly_table_assets(
    monkeypatch: pytest.MonkeyPatch,
    module: types.ModuleType,
    asset_name: str,
) -> None:
    """Tests hourly table assets."""
    context = dagster.build_asset_context(partition_key="2025-06-20-16:00")
    s3_resource = mock.Mock()
    snowflake = mock.Mock()
    merge_mock = mock.Mock()
    monkeypatch.setattr(
        partition_utils, "merge_partitions_into_table", merge_mock
    )

    getattr(module, asset_name)(context, s3_resource, snowflake)

    merge_mock.assert_called_once_with(
        context, s3_resource, snowflake, module._DATA_SET_DEF
    )
