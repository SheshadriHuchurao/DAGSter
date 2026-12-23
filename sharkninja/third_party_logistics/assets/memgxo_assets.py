"""In this module are the assets for the MEMGXO site's four 3PL reports.

Everything except this site's config list lives in `_gxo_family`, which its
module docstring explains: the shape of the load, why nothing is archived,
why there is no `time.sleep`, and why a partition rather than a cursor is
what stops a file being loaded twice.
"""

from typing import Final

import dagster
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import _gxo_family

# This site's own partitions, not both sites'. See
# `_gxo_family.build_partitions_def`.
_PARTITIONS_DEF: Final = _gxo_family.build_partitions_def("memgxo")

# A flat list of every asset, not one name per report, because
# `dagster.load_assets_from_modules` - which `utils.AssetLoader` calls -
# discovers a module level list whose every element is an asset. Keeping it
# to one list is also what lets `definitions.py` select the whole site's
# reports as one job.
#
# Both sites' assets take `gxo_sftp_resource`, not a resource of their
# own: one operator delivers both sites' reports to one account, which is
# what GDPM-10665 means by their sharing credentials and host.
MEMGXO_ASSETS: Final[list[dagster.AssetsDefinition]] = [
    asset
    for config in _constants.MEMGXO_CONFIGS
    for asset in _gxo_family.build_report_assets(config, _PARTITIONS_DEF)
]
