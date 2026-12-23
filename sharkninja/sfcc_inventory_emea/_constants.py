"""Constants for the SFCC inventory EMEA ingestion."""

from typing import Final

from sharkninja.common.division import DomainName

SFCC_INVENTORY_EMEA: Final = DomainName("sfcc_inventory_emea")
GROUP_NAME: Final = str(SFCC_INVENTORY_EMEA)
SCHEMA_NAME: Final = "SFCC_INVENTORY_EMEA"
S3_PREFIX: Final = "data/sfcc_inventory_emea/prod"
AWS_BUCKET_ENV: Final = "AWS_S3_BUCKET_NAME"

# Mapping of country code to (file_name, table_name).
COUNTRY_FILES: Final = {
    "AT": ("export-inventory_AT-SharkNinja.csv", "AT_INVENTORY"),
    "BE": ("export-inventory_BE-SharkNinja.csv", "BE_INVENTORY"),
    "CZ": ("export-inventory_CZ-SharkNinja.csv", "CZ_INVENTORY"),
    "DE": ("export-inventory_DE-SharkNinja.csv", "DE_INVENTORY"),
    "DK": ("export-inventory_DK-SharkNinja.csv", "DK_INVENTORY"),
    "ES": ("export-inventory_ES-SharkNinja.csv", "ES_INVENTORY"),
    "FR": ("export-inventory_FR-SharkNinja.csv", "FR_INVENTORY"),
    "GB": ("export-inventory_GB-SharkNinja.csv", "GB_INVENTORY"),
    "HU": ("export-inventory_HU-SharkNinja.csv", "HU_INVENTORY"),
    "IT": ("export-inventory_IT-SharkNinja.csv", "IT_INVENTORY"),
    "NL": ("export-inventory_NL-SharkNinja.csv", "NL_INVENTORY"),
    "NO": ("export-inventory_NO-SharkNinja.csv", "NO_INVENTORY"),
    "PL": ("export-inventory_PL-SharkNinja.csv", "PL_INVENTORY"),
    "PT": ("export-inventory_PT-SharkNinja.csv", "PT_INVENTORY"),
    "SE": ("export-inventory_SE-SharkNinja.csv", "SE_INVENTORY"),
}

# TikTok Shop marketplace inventory drops. Same CSV schema as the
# storefront-channel files above, but produced for the TikTok sales channel
# and named `export-inventory-marketplace_{COUNTRY}-SharkNinja.csv`. Loaded
# into dedicated `TIKTOK_{COUNTRY}_INVENTORY` tables so the channel stays
# distinguishable downstream.
TIKTOK_COUNTRY_FILES: Final = {
    "AT": (
        "export-inventory-marketplace_AT-SharkNinja.csv",
        "TIKTOK_AT_INVENTORY",
    ),
    "BE": (
        "export-inventory-marketplace_BE-SharkNinja.csv",
        "TIKTOK_BE_INVENTORY",
    ),
    "DE": (
        "export-inventory-marketplace_DE-SharkNinja.csv",
        "TIKTOK_DE_INVENTORY",
    ),
    "ES": (
        "export-inventory-marketplace_ES-SharkNinja.csv",
        "TIKTOK_ES_INVENTORY",
    ),
    "FR": (
        "export-inventory-marketplace_FR-SharkNinja.csv",
        "TIKTOK_FR_INVENTORY",
    ),
    "GB": (
        "export-inventory-marketplace_GB-SharkNinja.csv",
        "TIKTOK_GB_INVENTORY",
    ),
    "IT": (
        "export-inventory-marketplace_IT-SharkNinja.csv",
        "TIKTOK_IT_INVENTORY",
    ),
    "NL": (
        "export-inventory-marketplace_NL-SharkNinja.csv",
        "TIKTOK_NL_INVENTORY",
    ),
}
