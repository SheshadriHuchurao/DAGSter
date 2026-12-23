"""Constants for the MG Extension pipeline."""

from typing import Final

from sharkninja.common import constants, division

DOMAIN: Final = division.DomainName("mg_extension")
GROUP_NAME: Final = "mg_extension"
ASSET_NAME: Final = "mg_extension"

BUCKET: Final = constants.SFTP_S3_BUCKET
PREFIX: Final = "mguser/"
FILE_PATTERN: Final = r"^Data-Share-Extension-MGxSN-NA-20250101-\d{8}\.xlsx$"

SCHEMA: Final = "MEDIA_MARKETING"
TABLE: Final = "MANNING_GOTTLIEB_EXTENSION"

EXCEL_SHEET: Final = "Sheet"
EXCEL_HEADER_ROW: Final = 0

CRON_SCHEDULE: Final = "0 10 * * *"
CRON_TIMEZONE: Final = "UTC"

# The run follows the daily drop by under one hour, so an older file means a missed drop.
FRESHNESS_WARN_HOURS: Final = 12
