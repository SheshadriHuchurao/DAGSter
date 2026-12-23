"""constants for this project"""

from typing import Final

from dagster import EnvVar

GROUP_NAME: Final = "domo"
CHUNK_SIZE: int = 40000
BUCKET: Final = EnvVar("SSNA_DOMO_AWS_BUCKET").get_value()

HUB_CIRCANA_DATASET_ID: Final = "b8e5e0f6-5c43-48b9-af2c-73822eaf6dd6"
HUB_CIRCANA_STAGE_NAME: Final = "domo_stage_hub_circana"
HUB_CIRCANA_TABLE_NAME: Final = "THE_HUB_CIRCANA_2"

EMEA_POS_FORMATTED_DATASET_ID: Final = "59c20bc7-2ab3-43c4-ac96-92d9e8ebe209"
EMEA_POS_FORMATTED_STAGE_NAME: Final = "domo_stage_emea_pos_formatted"
EMEA_POS_FORMATTED_TABLE_NAME: Final = "EMEA_POS_FORMATTED"

EMEA_DISTRIBUTOR_SELL_THROUGH_DATASET_ID: Final = (
    "65eb0932-4c1d-4d85-bdbb-cf1e19599dfa"
)
EMEA_DISTRIBUTOR_SELL_THROUGH_STAGE_NAME: Final = (
    "domo_stage_emea_distributor_sell_through"
)
EMEA_DISTRIBUTOR_SELL_THROUGH_TABLE_NAME: Final = (
    "EMEA_DISTRIBUTOR_SELL_THROUGH"
)

US_WEEKLY_STORE_POS_DATASET_ID: Final = "5a25e257-3382-4bba-89f1-97965ca183a0"
US_WEEKLY_STORE_POS_STAGE_NAME: Final = "domo_stage_us_weekly_store_pos"
US_WEEKLY_STORE_POS_TABLE_NAME: Final = "US_WEEKLY_STORE_POS"

FEDEX_INVOICES_DATASET_ID: Final = "cf0341e6-6977-4981-9162-d0f13fbd2e74"
FEDEX_INVOICES_STAGE_NAME: Final = "fedex_invoices_stage"
FEDEX_INVOICES_TABLE_NAME: Final = "fedex_invoices"

BLACK_FRIDAY_POS_DAILY_DATASET_ID: Final = (
    "e643be8e-a7d5-44f2-ae6c-81e1a6de052c"
)
BLACK_FRIDAY_POS_DAILY_STAGE_NAME: Final = "domo_stage_black_friday_daily_pos"
BLACK_FRIDAY_POS_DAILY_TABLE_NAME: Final = "BLACK_FRIDAY_POS_DAILY"

NARVAR_HISTORICAL_SHIPMENT_DATASET_ID: Final = (
    "7b818c6e-37e5-462a-9b5d-20dee4d769a5"
)
NARVAR_HISTORICAL_SHIPMENT_STAGE_NAME: Final = (
    "domo_stage_narvar_shipment_historical"
)
NARVAR_HISTORICAL_SHIPMENT_TABLE_NAME: Final = "NARVAR_SHIPMENT_HISTORICAL"

SHIPPING_LABEL_DATASET_ID: Final = "0d5ccdd0-ed67-4f13-8688-5b1beabf36f6"
SHIPPING_LABEL_STAGE_NAME: Final = "domo_stage_shipping_label"
SHIPPING_LABEL_TABLE_NAME: Final = "SHIPPING_LABEL"

CARRIER_PICKUP_DATASET_ID: Final = "b78d08b5-61b0-4b4e-90d7-e0d686d20f1d"
CARRIER_PICKUP_STAGE_NAME: Final = "domo_stage_carrier_pickup"
CARRIER_PICKUP_TABLE_NAME: Final = "CARRIER_PICKUP"
