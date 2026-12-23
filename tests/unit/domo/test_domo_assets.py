"""Tests for DOMO assets schema definitions."""

from sharkninja.domo._constants import (
    FEDEX_INVOICES_DATASET_ID,
    FEDEX_INVOICES_STAGE_NAME,
    FEDEX_INVOICES_TABLE_NAME,
    NARVAR_HISTORICAL_SHIPMENT_DATASET_ID,
    NARVAR_HISTORICAL_SHIPMENT_STAGE_NAME,
    NARVAR_HISTORICAL_SHIPMENT_TABLE_NAME,
)
from sharkninja.domo.assets.domo_assets import (
    CREATE_FEDEX_INVOICES_TABLE,
    CREATE_HUB_CIRCANA_TABLE,
    CREATE_NARVAR_HISTORICAL_SHIPMENT_TABLE,
    FEDEX_INVOICES_CONFIG,
    NARVAR_HISTORICAL_SHIPMENT_CONFIG,
)


def test_in_stock_percentage_column_in_schema():
    """Test that the 'In Stock %' column is present in the SSNA POS table schema."""
    # Verify the column is defined in the schema
    assert '"In Stock %" VARCHAR(16777216)' in CREATE_HUB_CIRCANA_TABLE

    # Verify the old hyphenated name is not present
    assert '"In-Stock %" VARCHAR(16777216)' not in CREATE_HUB_CIRCANA_TABLE


def test_schema_has_required_inventory_columns():
    """Test that all required inventory-related columns are present in the schema."""
    required_columns = [
        '"Store OH Units" VARCHAR(16777216)',
        '"DC OH Units" VARCHAR(16777216)',
        '"Total OH Units" VARCHAR(16777216)',
        '"In Stock %" VARCHAR(16777216)',
    ]

    for column in required_columns:
        assert column in CREATE_HUB_CIRCANA_TABLE


def test_fedex_invoices_config():
    """Test that FedEx Invoices config is properly initialized with correct values."""
    assert FEDEX_INVOICES_CONFIG.dataset_id == FEDEX_INVOICES_DATASET_ID
    assert FEDEX_INVOICES_CONFIG.stage_name == FEDEX_INVOICES_STAGE_NAME
    assert FEDEX_INVOICES_CONFIG.table_name == FEDEX_INVOICES_TABLE_NAME
    assert (
        FEDEX_INVOICES_CONFIG.create_table_sql == CREATE_FEDEX_INVOICES_TABLE
    )


def test_fedex_invoices_table_has_required_columns():
    """Test that FedEx Invoices table has all required invoice columns."""
    required_columns = [
        '"Master EDI No" NUMBER(38,0)',
        '"Invoice Number" NUMBER(38,0)',
        '"Invoice Date" DATE',
        '"Tracking Number" VARCHAR(16777216)',
        '"Ship Date" DATE',
        '"Net Chrg" NUMBER(38,10)',
        '"Freight Amt" NUMBER(38,10)',
        '"Fuel Amt" NUMBER(38,10)',
        '"Shipper Name" VARCHAR(16777216)',
        '"Shipper Company" VARCHAR(16777216)',
        '"Recipient Name" VARCHAR(16777216)',
        '"Recipient Company" VARCHAR(16777216)',
        '"NewFileName" VARCHAR(16777216)',
        '"SourceFileDate" DATE',
    ]

    for column in required_columns:
        assert (
            column in CREATE_FEDEX_INVOICES_TABLE
        ), f"Missing column: {column}"


def test_fedex_invoices_table_has_charge_columns():
    """Test that FedEx Invoices table includes all charge-related columns."""
    # Test that charge columns 1-23 are present
    for i in range(1, 24):
        column_name = f'"Chrg {i}"'
        assert (
            column_name in CREATE_FEDEX_INVOICES_TABLE
        ), f"Missing charge column: {column_name}"


def test_fedex_invoices_table_has_address_columns():
    """Test that FedEx Invoices table includes all address-related columns."""
    address_columns = [
        '"Shipper Address 1" VARCHAR(16777216)',
        '"Shipper Address 2" VARCHAR(16777216)',
        '"Shipper City" VARCHAR(16777216)',
        '"Recipient Address 1" VARCHAR(16777216)',
        '"Recipient Address 2" VARCHAR(16777216)',
        '"Recipient City" VARCHAR(16777216)',
        '"Orig Recip Adr 1" VARCHAR(16777216)',
        '"Orig Recip Adr 2" VARCHAR(16777216)',
    ]

    for column in address_columns:
        assert (
            column in CREATE_FEDEX_INVOICES_TABLE
        ), f"Missing column: {column}"


def test_fedex_invoices_table_has_special_columns():
    """Test that FedEx Invoices table includes the N/A and N A columns."""
    # These columns exist in the CSV header and need to be in the table
    assert '"N/A" VARCHAR(16777216)' in CREATE_FEDEX_INVOICES_TABLE
    assert '"N A" VARCHAR(16777216)' in CREATE_FEDEX_INVOICES_TABLE


def test_fedex_invoices_table_column_count():
    """Test that FedEx Invoices table has the expected number of columns (202)."""
    # Count column definitions (lines with column name and data type)
    import re

    column_pattern = r'^\s+"[^"]+"\s+(VARCHAR|NUMBER|DATE|FLOAT)'
    columns = re.findall(
        column_pattern, CREATE_FEDEX_INVOICES_TABLE, re.MULTILINE
    )

    # Should have 202 columns to match the CSV header
    assert (
        len(columns) == 202
    ), f"Expected 202 columns but found {len(columns)}"


def test_fedex_invoices_table_has_create_or_replace():
    """Test that FedEx Invoices table uses CREATE OR REPLACE syntax."""
    assert "CREATE OR REPLACE TABLE" in CREATE_FEDEX_INVOICES_TABLE


def test_fedex_invoices_constants_are_correct():
    """Test that FedEx Invoices constants match expected values for GDPM-5318."""
    assert FEDEX_INVOICES_DATASET_ID == "cf0341e6-6977-4981-9162-d0f13fbd2e74"
    assert FEDEX_INVOICES_STAGE_NAME == "fedex_invoices_stage"
    assert FEDEX_INVOICES_TABLE_NAME == "fedex_invoices"


def test_narvar_historical_shipment_config():
    """Test Narvar historical shipment config is properly initialized."""
    assert (
        NARVAR_HISTORICAL_SHIPMENT_CONFIG.dataset_id
        == NARVAR_HISTORICAL_SHIPMENT_DATASET_ID
    )
    assert (
        NARVAR_HISTORICAL_SHIPMENT_CONFIG.stage_name
        == NARVAR_HISTORICAL_SHIPMENT_STAGE_NAME
    )
    assert (
        NARVAR_HISTORICAL_SHIPMENT_CONFIG.table_name
        == NARVAR_HISTORICAL_SHIPMENT_TABLE_NAME
    )
    assert (
        NARVAR_HISTORICAL_SHIPMENT_CONFIG.create_table_sql
        == CREATE_NARVAR_HISTORICAL_SHIPMENT_TABLE
    )


def test_narvar_historical_shipment_constants_are_correct():
    """Test Narvar historical shipment constants match expected values."""
    assert (
        NARVAR_HISTORICAL_SHIPMENT_DATASET_ID
        == "7b818c6e-37e5-462a-9b5d-20dee4d769a5"
    )
    assert (
        NARVAR_HISTORICAL_SHIPMENT_STAGE_NAME
        == "domo_stage_narvar_shipment_historical"
    )
    assert (
        NARVAR_HISTORICAL_SHIPMENT_TABLE_NAME == "NARVAR_SHIPMENT_HISTORICAL"
    )


def test_narvar_historical_shipment_table_has_required_columns():
    """Test Narvar historical shipment table has all required columns."""
    required_columns = [
        '"carrier_moniker" VARCHAR(16777216)',
        '"tracking_number" VARCHAR(16777216)',
        '"event_derived_ts" TIMESTAMP_NTZ',
        '"order_number" VARCHAR(16777216)',
        '"detailed_event_status" VARCHAR(16777216)',
        '"Delete if not null" VARCHAR(16777216)',
        '"retailer_moniker" VARCHAR(16777216)',
        '"order_date" TIMESTAMP_NTZ',
        '"ship_date" TIMESTAMP_NTZ',
        '"event_ts" TIMESTAMP_NTZ',
        '"event_code" INTEGER',
        '"event_created_ts" VARCHAR(16777216)',
        '"Unique Identifier" VARCHAR(16777216)',
        '"event_status" VARCHAR(16777216)',
        '"UI Narvar" VARCHAR(16777216)',
    ]

    for column in required_columns:
        assert (
            column in CREATE_NARVAR_HISTORICAL_SHIPMENT_TABLE
        ), f"Missing column: {column}"


def test_narvar_historical_shipment_table_has_create_or_replace():
    """Test Narvar historical shipment table uses CREATE OR REPLACE syntax."""
    assert "CREATE OR REPLACE TABLE" in CREATE_NARVAR_HISTORICAL_SHIPMENT_TABLE


def test_narvar_historical_shipment_table_column_count():
    """Test Narvar historical shipment table has expected number of columns."""
    import re

    column_pattern = (
        r'^\s+"[^"]+"\s+(VARCHAR|NUMBER|DATE|FLOAT|INTEGER|TIMESTAMP_NTZ)'
    )
    columns = re.findall(
        column_pattern,
        CREATE_NARVAR_HISTORICAL_SHIPMENT_TABLE,
        re.MULTILINE,
    )

    # Should have 15 columns based on the schema
    assert len(columns) == 15, f"Expected 15 columns but found {len(columns)}"
