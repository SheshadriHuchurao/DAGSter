"""Constants for the Involved Media project."""

from typing import Final

from sharkninja.common import division

GROUP_NAME: Final = "involved_media"
DOMAIN: Final = division.DomainName("involved_media")
DATA_SET_DEF: Final = division.UnpartitionedDataSetDef(
    DOMAIN,
    "im_daily_export",
)
