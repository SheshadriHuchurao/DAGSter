"""Constants for the Horizon Media ingestion pipeline."""

from typing import Final

from sharkninja.common import division

GROUP_NAME: Final = "horizon_media"
DOMAIN_NAME: Final = division.DomainName("horizon_media")
SCHEMA_NAME: Final = "HORIZON_MEDIA"
TABLE_NAME: Final = "SNINJA_FLIGHTING_FEED_ACTUALS"
SOURCE_KEY: Final = (
    "outgoing/us-data-feed/sninja_flighting_feed_actuals_v2.csv"
)
WAREHOUSE: Final = "DATA_ENG_LARGE"
