"""Constants for the SharePoint export module."""

import pathlib
from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("sharepoint_export")
SITE_NAME: Final = "ITIntranet/GlobalDataExports"
SALES_FOLDER: Final = "Sales"
CONSENSUS_FOLDER: Final = f"{SALES_FOLDER}/ConsensusSnapshot"
TMP_DIR: Final = pathlib.Path("./tmp_sharepoint_export")

SQL_DIR: Final = pathlib.Path(__file__).parent / "sql"
DATABASE_NAME: Final = "PROD"

SENSOR_INTERVAL_SECONDS: Final = 14400  # 4 hours
