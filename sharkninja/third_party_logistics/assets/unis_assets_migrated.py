"""In this module are the assets for the two UNIS reports.

Everything except the config list lives in `_unis_family`, whose module
docstring explains the shape of the load.
"""

from typing import Final

import dagster
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import _unis_family

# A flat list of every asset rather than one name per report, because
# `dagster.load_assets_from_modules` - which `utils.AssetLoader` calls -
# discovers a module level list whose every element is an asset. One list is
# not one job: `_unis_migrated_automation` builds a job per report, so a
# day one report does not deliver cannot fail the other.
UNIS_MIGRATED_ASSETS: Final[list[dagster.AssetsDefinition]] = [
    asset
    for config in _constants.UNIS_MIGRATED_CONFIGS
    for asset in _unis_family.build_report_assets(config)
]
