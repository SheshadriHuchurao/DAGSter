"""Dagster assets for the CreatorIQ EGC instance.

The same assets as the main instance, read with the EGC key into its own
schema.
"""

import dagster

from .. import _constants
from . import ingest

# Module-level so utils.AssetLoader can discover the factory-built assets.
all_assets: list[dagster.AssetsDefinition] = [
    asset
    for table in _constants.EGC_TABLES
    for asset in ingest.build_table_assets(table)
]
