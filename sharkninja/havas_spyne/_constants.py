"""Constants for the Havas Spyne pipeline."""

from typing import Final

from sharkninja.common import constants, division

DOMAIN: Final = division.DomainName("havas_spyne")
GROUP_NAME: Final = "havas_spyne"
ASSET_NAME: Final = "havas_spyne"

BUCKET: Final = constants.SFTP_S3_BUCKET
PREFIX: Final = "havas/To_SharkNinja/"
FILE_PATTERN: Final = r"^spyne_shark_ninja_export_.+\.csv$"

SCHEMA: Final = "MEDIA_MARKETING"
TABLE: Final = "HAVAS_SPYNE"

CRON_SCHEDULE: Final = "30 4 * * *"
CRON_TIMEZONE: Final = "America/New_York"
