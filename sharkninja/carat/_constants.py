"""Constants for the Carat Spend pipeline."""

from typing import Final

from sharkninja.common import constants, division

DOMAIN: Final = division.DomainName("carat")
GROUP_NAME: Final = "carat"
ASSET_NAME: Final = "carat_spend"

BUCKET: Final = constants.SFTP_S3_BUCKET
PREFIX: Final = "carat/To_SharkNinja/"
FILE_PATTERN: Final = r"^SharkNinja_DataTransfer_.+\.csv$"

SCHEMA: Final = "MEDIA_MARKETING"
TABLE: Final = "CARAT_SPEND"

CRON_SCHEDULE: Final = "30 3 * * *"
CRON_TIMEZONE: Final = "America/New_York"
