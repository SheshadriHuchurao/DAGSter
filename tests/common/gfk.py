"""This package contains helper code for various types of GfK tests."""

import hashlib
import pathlib
from typing import Final

from sharkninja.gfk.assets import weekly

# It is fine for tests to access protected members.
# pylint: disable=protected-access

BRAND_FILE_HEADER: Final = [
    "ReportingProductgroup",
    "SDA TOTAL TYPES",
    "ATTRIBUTE 1",
    "ATTRIBUTE 2",
    "ATTRIBUTE 3",
    "ATTRIBUTE 4",
    "ATTRIBUTE 5",
    "Channel/Price Segment",
    "BRAND",
    "Period",
    "Country",
    "SALES VALUE <LC>",
    "SALES UNITS",
    "UNW. DIST",
    "WGT. DIST",
    "SELLING SHOPS",
]


def assert_csv_files_have_expected_checksum(
    expected_checksum: str, run_id: str
) -> None:
    """Asserts that all CSV files in the test data directory have the expected checksum."""
    s3_weekly_dir = weekly._get_s3_destined_dir(run_id) / "GFK/weekly"
    assert _calculate_dir_checksum(s3_weekly_dir) == expected_checksum


def _calculate_dir_checksum(directory: pathlib.Path) -> str:
    """Calculates a SHA256 checksum of all files in a directory."""
    hash_obj = hashlib.sha256()
    for path in sorted(directory.rglob("*")):
        if path.is_file():
            # Include file path and contents in the hash
            hash_obj.update(str(path.relative_to(directory)).encode())
            with path.open("rb") as f:
                while chunk := f.read(8192):
                    hash_obj.update(chunk)
    return hash_obj.hexdigest()
