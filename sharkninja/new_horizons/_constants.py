"""In this module are constants shared within this package."""

import pathlib
from typing import Final

import dagster
from sharkninja.common import division

BASE_REMOTE_DIR: Final = pathlib.Path("/NewHorizons")
TO_SNOWFLAKE: Final = "NewHorizons_SNDW_to_Snowflake"
TO_SNOWFLAKE_TEST: Final = "NewHorizons_SNDW_to_Snowflake_Test"
NEW_HORIZONS: Final = division.DomainName("new_horizons")
NEW_HORIZONS_TEST: Final = division.DomainName("new_horizons_test")
INV_FILE_NAME: Final = "NewHorizonInv.zip"
POSO_FILE_NAME: Final = "NewHorizonPOSO.zip"
SHIP_TO_FILE_NAME: Final = "NewHorizonShipTo.zip"
_LOWEST_DIRS: Final = (
    TO_SNOWFLAKE,
    TO_SNOWFLAKE_TEST,
)
_FILES: Final = (
    "NewHorizonCustOpenOrderShipmentWK.zip",
    "NewHorizonCustomers.zip",
    "NewHorizonDomesticPO.zip",
    INV_FILE_NAME,
    "NewHorizonItems.zip",
    "NewHorizonOpenPO.zip",
    SHIP_TO_FILE_NAME,
)
PARTITIONS_DEF: Final = dagster.StaticPartitionsDefinition(
    [f"{dir_}/{file}" for dir_ in _LOWEST_DIRS for file in _FILES]
)
