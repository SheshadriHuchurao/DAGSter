"""Unit tests for the module `sr_and_employee`."""

import gzip
import pathlib
from unittest import mock

import pandas as pd
import pytest

import dagster
from sharkninja.dtc_pricing import _constants
from sharkninja.dtc_pricing.assets import _common, sr_and_employee

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_add_country_column_extracts_country_code() -> None:
    """Tests that `_add_country_column` extracts country codes from source."""
    df = pd.DataFrame(
        {
            _constants.SITE_SKU: ["SKU1", "SKU2", "SKU3"],
            "SOURCE_COL": ["US-SRP", "CA-EMP-SRP", "MX-SRP"],
        }
    )

    sr_and_employee._add_country_column(df, "SOURCE_COL")

    expected_countries = ["US", "CA", "MX"]
    assert df[_common.COUNTRY].tolist() == expected_countries


def test_add_country_column_handles_multiple_hyphens() -> None:
    """Tests that country extraction handles column names with extra hyphens."""
    df = pd.DataFrame(
        {
            _constants.SITE_SKU: ["SKU1"],
            "SOURCE_COL": ["CA-EMP-SRP"],
        }
    )

    sr_and_employee._add_country_column(df, "SOURCE_COL")

    assert df[_common.COUNTRY].iloc[0] == "CA"


def test_dtc_pricing_sr_and_employee_local_downloads_file(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests that the local asset downloads a file from S3."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)
    monkeypatch.setattr(
        sr_and_employee, "_RAW_FILE_PATH", tmp_path / "test.csv"
    )

    mock_s3_client = mock.Mock()
    mock_s3_resource = mock.Mock()
    mock_s3_resource.get_client.return_value = mock_s3_client

    context = dagster.build_asset_context()

    result = sr_and_employee.dtc_pricing_sr_and_employee_local(
        context, mock_s3_resource
    )

    mock_s3_client.download_file.assert_called_once_with(
        Bucket=_constants.S3_BUCKET,
        Key=_constants.SR_AND_EMPLOYEE_S3_KEY,
        Filename=str(tmp_path / "test.csv"),
    )
    assert result == tmp_path / "test.csv"


def test_dtc_pricing_sr_and_employee_gzipped_transforms_data(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests that the gzipped asset transforms CSV data correctly."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)
    gzipped_path = tmp_path / "sr_and_employee.csv.gz"
    monkeypatch.setattr(sr_and_employee, "_GZIPPED_FILE_PATH", gzipped_path)

    raw_file_path = tmp_path / "input.csv"
    raw_df = pd.DataFrame(
        {
            "SKU": ["SKU1", "SKU2"],
            "US-SRP": [100.0, 200.0],
            "CA-SRP": [130.0, 260.0],
            "MX-SRP": [2000.0, 4000.0],
            "US-EMP-SRP": [80.0, 160.0],
            "CA-EMP-SRP": [104.0, 208.0],
            "MX-EMP-SRP": [1600.0, 3200.0],
        }
    )
    raw_df.to_csv(raw_file_path, index=False)

    context = dagster.build_asset_context()

    result = sr_and_employee.dtc_pricing_sr_and_employee_gzipped(
        context, raw_file_path
    )

    assert result == gzipped_path
    assert gzipped_path.exists()

    with gzip.open(gzipped_path, "rt") as f:
        output_df = pd.read_csv(f)

    assert list(output_df.columns) == [
        _constants.SITE_SKU,
        _common.COUNTRY,
        _common.CURRENCY_CODE,
        sr_and_employee._SUGGESTED_RETAIL_PRICE,
        sr_and_employee._EMPLOYEE_SALE_PRICE,
    ]

    assert len(output_df) == 6  # 2 SKUs * 3 countries

    us_sku1 = output_df[
        (output_df[_constants.SITE_SKU] == "SKU1")
        & (output_df[_common.COUNTRY] == "US")
    ]
    assert len(us_sku1) == 1
    assert us_sku1[sr_and_employee._SUGGESTED_RETAIL_PRICE].iloc[0] == 100.0
    assert us_sku1[sr_and_employee._EMPLOYEE_SALE_PRICE].iloc[0] == 80.0
    assert us_sku1[_common.CURRENCY_CODE].iloc[0] == "USD"


def test_dtc_pricing_sr_and_employee_gzipped_renames_sku_column(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests that the SKU column is renamed to SITE_SKU."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)
    gzipped_path = tmp_path / "sr_and_employee.csv.gz"
    monkeypatch.setattr(sr_and_employee, "_GZIPPED_FILE_PATH", gzipped_path)

    raw_file_path = tmp_path / "input.csv"
    raw_df = pd.DataFrame(
        {
            "SKU": ["ORIGINAL_SKU"],
            "US-SRP": [100.0],
            "CA-SRP": [130.0],
            "MX-SRP": [2000.0],
            "US-EMP-SRP": [80.0],
            "CA-EMP-SRP": [104.0],
            "MX-EMP-SRP": [1600.0],
        }
    )
    raw_df.to_csv(raw_file_path, index=False)

    context = dagster.build_asset_context()

    sr_and_employee.dtc_pricing_sr_and_employee_gzipped(context, raw_file_path)

    with gzip.open(gzipped_path, "rt") as f:
        output_df = pd.read_csv(f)

    assert _constants.SITE_SKU in output_df.columns
    assert "SKU" not in output_df.columns
    assert "ORIGINAL_SKU" in output_df[_constants.SITE_SKU].values


def test_dtc_pricing_sr_and_employee_gzipped_maps_currency_codes(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests that currency codes are correctly mapped to countries."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)
    gzipped_path = tmp_path / "sr_and_employee.csv.gz"
    monkeypatch.setattr(sr_and_employee, "_GZIPPED_FILE_PATH", gzipped_path)

    raw_file_path = tmp_path / "input.csv"
    raw_df = pd.DataFrame(
        {
            "SKU": ["SKU1"],
            "US-SRP": [100.0],
            "CA-SRP": [130.0],
            "MX-SRP": [2000.0],
            "US-EMP-SRP": [80.0],
            "CA-EMP-SRP": [104.0],
            "MX-EMP-SRP": [1600.0],
        }
    )
    raw_df.to_csv(raw_file_path, index=False)

    context = dagster.build_asset_context()

    sr_and_employee.dtc_pricing_sr_and_employee_gzipped(context, raw_file_path)

    with gzip.open(gzipped_path, "rt") as f:
        output_df = pd.read_csv(f)

    currency_by_country = dict(
        zip(
            output_df[_common.COUNTRY],
            output_df[_common.CURRENCY_CODE],
        )
    )
    assert currency_by_country["US"] == "USD"
    assert currency_by_country["CA"] == "CAD"
    assert currency_by_country["MX"] == "MXN"


def test_dtc_pricing_sr_and_employee_in_s3_bucket_uploads_file() -> None:
    """Tests that the S3 asset uploads a file."""
    mock_s3_resource = mock.Mock()
    gzipped_file_path = pathlib.Path("/tmp/test.csv.gz")

    with mock.patch.object(
        sr_and_employee.utils, "upload_file_to_s3"
    ) as mock_upload:
        sr_and_employee.dtc_pricing_sr_and_employee_in_s3_bucket(
            mock_s3_resource, gzipped_file_path
        )

        mock_upload.assert_called_once_with(
            mock_s3_resource,
            sr_and_employee._DATA_SET_DEF,
            gzipped_file_path,
        )


def test_dtc_pricing_sr_and_employee_snowflake_table_creates_and_copies() -> (
    None
):
    """Tests that the Snowflake asset creates a table and copies data."""
    mock_s3_resource = mock.Mock()
    mock_snowflake = mock.Mock()
    mock_connection = mock.Mock()
    mock_snowflake.get_connection.return_value.__enter__ = mock.Mock(
        return_value=mock_connection
    )
    mock_snowflake.get_connection.return_value.__exit__ = mock.Mock(
        return_value=None
    )

    context = dagster.build_asset_context()

    with mock.patch.object(
        _common.sn_snowflake, "Client"
    ) as mock_client_class:
        mock_client = mock.Mock()
        mock_client_class.return_value = mock_client

        sr_and_employee.dtc_pricing_sr_and_employee_snowflake_table(
            context, mock_s3_resource, mock_snowflake
        )

        mock_client.create_table_declare_schema.assert_called_once()
        mock_client.copy_into_table_loaded_time.assert_called_once()
