"""Every feed's two assets, gathered for `utils.AssetLoader`.

The assets themselves are built by `_factory.build_feed_assets`.
"""

from typing import Final

import dagster
from sharkninja.vendor_email import catalog
from sharkninja.vendor_email.assets import _factory

ASSETS: Final[list[dagster.AssetsDefinition]] = [
    asset
    for feed in catalog.FEEDS
    for asset in _factory.build_feed_assets(feed)
]
