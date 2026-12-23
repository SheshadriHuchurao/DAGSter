"""Constants for the OMD pipeline."""

from typing import Final

from sharkninja.common import constants, division

DOMAIN: Final = division.DomainName("omd_media")
GROUP_NAME: Final = "omd_media"
ASSET_NAME: Final = "omd_media"

BUCKET: Final = constants.SFTP_S3_BUCKET
PREFIX: Final = "omd/To_SharkNinja/"
FILE_PATTERN: Final = r"^mrt_export__sharkninja_digital_full_.+_1\.csv$"

SCHEMA: Final = "MEDIA_MARKETING"
TABLE: Final = "OMD"

CRON_SCHEDULE: Final = "0 4 * * *"
CRON_TIMEZONE: Final = "America/New_York"
