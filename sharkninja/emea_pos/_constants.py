"""This module contains constants shared across this subpackage."""

import pathlib
import types
import zoneinfo
from typing import Final

from sharkninja.common import division

EMEA_POS: Final = division.DomainName("emea_pos")

EDI_SUFFIX: Final = ".edi"

CURRYS_PREFIX: Final = "41109"
# A mapping from filename prefixes to destination S3 folders.
PREFIX_TO_FOLDER: Final = types.MappingProxyType(
    {
        CURRYS_PREFIX: "currys_uk",
        "41114": "jlp_uk",
        "45221": "euronicsdaily_de",
        "41261": "expert_za",
    }
)

TIME_ZONE: Final = zoneinfo.ZoneInfo("America/Chicago")

# `datetime.date.weekday()` numbers Monday 0 through Sunday 6.
SATURDAY: Final = 5

# The directory the retailers drop files into. The `sftp_dagster` account lands
# in the server root at login and every file sits directly in it.
SFTP_DIRECTORY: Final = pathlib.Path("/")
# The directory files are moved to once they are in S3. It must already exist
# on the server, for an SFTP rename does not create directories.
ARCHIVE_SFTP_DIRECTORY: Final = pathlib.Path("/archive")
