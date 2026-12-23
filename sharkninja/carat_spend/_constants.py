"""In this module are constants shared within this package."""

from typing import Any, Dict, Final, List

from sharkninja.common import constants

BUCKET_URL = f"s3://{constants.SFTP_S3_BUCKET}"

GROUP_NAME: Final = "Carat_spend"

# Destination Snowflake table (lands in the GROUP_NAME schema). The database is
# read at runtime from the SNOWFLAKE_DATABASE env var, never hardcoded.
TABLE_NAME: Final = "carat_spend_export"

# Carat Spend drops a full-snapshot CSV daily at 09:00 Paris time into
# the To_SharkNinja folder, named SharkNinja_DataTransfer_*.csv.
VENDOR_CONFIGS: List[Dict[str, Any]] = [
    {
        "vendor": "carat_spend",
        "header": 0,
        "file_glob": "SharkNinja_DataTransfer_*.csv",
        "prefix": "carat/To_SharkNinja",
    }
]
