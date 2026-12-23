"""Constants for the Circana S3 ingestion pipeline."""

from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("circana_s3")
GROUP_NAME: Final = "circana_s3"

BUCKET: Final = "sn-prod-circana"
PREFIXES: Final = ("us/", "canada/", "mexico/")

COOKWARE_CUTLERY_CATEGORIES: Final = ("Cookware", "Cutlery")
BRAND_PATTERN: Final = r"Brand Level.*\.csv$"
ITEM_PATTERN: Final = r"Item Level.*\.csv$"

SCHEMA: Final = "CIRCANA"
BRAND_TABLE: Final = "CIRCANA_BRAND"
ITEM_TABLE: Final = "CIRCANA_ITEM"
COOKWARE_CUTLERY_BRAND_TABLE: Final = "CIRCANA_COOKWARE_CUTLERY_BRAND"
COOKWARE_CUTLERY_ITEM_TABLE: Final = "CIRCANA_COOKWARE_CUTLERY_ITEM"
HISTORY_TABLE: Final = "_LOAD_HISTORY"

RAW_FILENAME_COLUMN: Final = "_RAW_FILENAME"
FILE_SOURCE_COLUMN: Final = "_FILE_SOURCE"
LOADED_AT_COLUMN: Final = "_LOADED_AT"

CRON_SCHEDULE: Final = "0 6 * * *"
CRON_TIMEZONE: Final = "America/New_York"
