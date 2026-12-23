"""In this module are constants shared within this package."""

from typing import Any, Dict, List

from sharkninja.common import constants

BUCKET_URL = f"s3://{constants.SFTP_S3_BUCKET}"

VENDOR_CONFIGS: List[Dict[str, Any]] = [
    {
        "vendor": "spyne_shark",
        "header": 0,
        "file_glob": "spyne_shark_ninja_export_*.csv",
        "prefix": "havas/To_SharkNinja",
    }
]
