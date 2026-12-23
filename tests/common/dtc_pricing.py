"""This module contains helper code for various DTC pricing tests."""

from collections.abc import Mapping

from sharkninja.common import share_point


def get_share_point_resource(
    resources: Mapping[str, object],
) -> share_point.Resource:
    """Initializes and returns the SharePoint resource."""
    uninitialized = resources["share_point_resource"]
    assert isinstance(uninitialized, share_point.Resource)
    resource = uninitialized.process_config_and_initialize()
    assert isinstance(resource, share_point.Resource)
    return resource
