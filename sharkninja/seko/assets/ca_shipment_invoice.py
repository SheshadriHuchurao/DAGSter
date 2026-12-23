"""The assets carrying North American Freight Group's Canadian invoices to Snowflake.

The chain itself is built by `_common.build_invoice_assets`, which both
carriers share. This module exists so that `utils.AssetLoader` has a
module to load the region's assets from.
"""

from typing import Final

import dagster
from sharkninja.seko import _constants
from sharkninja.seko.assets import _common

ASSETS: Final[list[dagster.AssetsDefinition]] = _common.build_invoice_assets(
    _constants.CANADA
)
