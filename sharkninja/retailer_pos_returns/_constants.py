"""In this module are constants shared within this package."""

import pathlib
from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("retailer_pos_returns")
SFTP_ROOT_DIR: Final = pathlib.Path("/retailer_pos_returns/rawdata")

SENSOR_INTERVAL_SECONDS: Final = 60 * 60 * 24
"""How often the sensor scans the SFTP folders. Retailers upload at
most a few times a month, so daily is generous"""
