"""In this module are constants shared within this package."""

from typing import Any, Dict, Final, List

from sharkninja.common import constants

BUCKET_URL = f"s3://{constants.SFTP_S3_BUCKET}"

GROUP_NAME: Final = "omd"

# Destination Snowflake table (lands in the GROUP_NAME schema). The database is
# read at runtime from the SNOWFLAKE_DATABASE env var, never hardcoded.
TABLE_NAME: Final = "omd_export"

# OMD drops vendor files into the omd/To_SharkNinja folder.
VENDOR_CONFIGS: List[Dict[str, Any]] = [
    {
        "vendor": "omd",
        "header": 0,
        "file_glob": "mrt_export__sharkninja_digital_full_*_1.csv",
        "prefix": "omd/To_SharkNinja",
    }
]
