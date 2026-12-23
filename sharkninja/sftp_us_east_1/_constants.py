"""In this module are constants shared within this package."""

from sharkninja.common import constants

BUCKET_URL = f"s3://{constants.SFTP_S3_BUCKET}"

VENDOR_CONFIGS = [
    {
        "vendor": "manning_gottlieb",
        "sheet_name": "Data Source",
        "header": 6,
        "file_glob": "mguser/MGxSN*.xlsx",
        "prefix": "mguser",
    }
]
