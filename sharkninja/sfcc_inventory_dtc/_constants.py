"""Constants for the SFCC inventory DTC ingestion."""

from typing import Final

from sharkninja.common.division import DomainName

SFCC_INVENTORY_DTC: Final = DomainName("sfcc_inventory_dtc")
GROUP_NAME: Final = str(SFCC_INVENTORY_DTC)
SCHEMA_NAME: Final = "SFCC_INVENTORY_DTC"
S3_PREFIX: Final = "data/sfcc_inventory/prod"
AWS_BUCKET_ENV: Final = "AWS_S3_BUCKET_NAME"

CA_TABLE_NAME: Final = "CA_INVENTORY"
MX_TABLE_NAME: Final = "MX_INVENTORY"
US_TABLE_NAME: Final = "US_INVENTORY"

CA_FILE_NAME: Final = "export-inventory_CA-SharkNinja.csv"
MX_FILE_NAME: Final = "export-inventory_MX-SharkNinja.csv"
US_FILE_NAME: Final = "export-inventory_US-SharkNinja.csv"

# Downstream models take the sales channel from the TIKTOK_ name prefix.
TIKTOK_MX_TABLE_NAME: Final = "TIKTOK_MX_INVENTORY"
TIKTOK_US_TABLE_NAME: Final = "TIKTOK_US_INVENTORY"

TIKTOK_MX_FILE_NAME: Final = "export-inventory-marketplace_MX-SharkNinja.csv"
TIKTOK_US_FILE_NAME: Final = "export-inventory-marketplace_US-SharkNinja.csv"
