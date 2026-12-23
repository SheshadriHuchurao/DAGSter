"""In this module are constants shared within this package."""

from typing import Any, Dict, List

from sharkninja.common import constants

BUCKET_URL = f"s3://{constants.SFTP_S3_BUCKET}"

VENDOR_CONFIGS: List[Dict[str, Any]] = [
    {
        "vendor": "manning_gottlieb",
        "sheet_name": "Data Source",
        "header": 6,
        "file_glob": "Data Share Extension MG x SN-*-20251001-*.xlsx",
        "prefix": "mguser",
    }
]
