"""In this module is an object which contains the Bootstrap Dagster definitions."""

import dagster
from dagster import load_assets_from_package_module

from . import _constants
from . import assets as project_assets

all_assets = load_assets_from_package_module(
    project_assets, group_name=_constants.GROUP_NAME
)

defs = dagster.Definitions(assets=all_assets)
