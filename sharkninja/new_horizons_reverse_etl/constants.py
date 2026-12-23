"""In this module are constants shared within this package."""

GROUP_NAME = "new_horizons_reverse_etl"
BASE_PATH = "data/global_data_etl"
PORT = 22
NEW_HORIZONS_PREFIX_MAP = {
    "oracle_test/outbound_data_shares/new_horizon": "NewHorizons/NewHorizonsTest/oracle_test",
    "oracle_dev3/outbound_data_shares/new_horizon": "NewHorizons/NewHorizonsTest/oracle_dev3",
    "oracle_dev5/outbound_data_shares/new_horizon": "NewHorizons/NewHorizonsTest/oracle_dev5",
    "oracle_dev6/outbound_data_shares/new_horizon": "NewHorizons/NewHorizonsTest/oracle_dev6",
    "oracle_dev10/outbound_data_shares/new_horizon": "NewHorizons/NewHorizonsTest/oracle_dev10",
    "test/outbound_data_shares/new_horizon": "NewHorizons/NewHorizonsTest",
    "prod/outbound_data_shares/new_horizon": "NewHorizons/NewHorizons/Oracle_Prod",
}
