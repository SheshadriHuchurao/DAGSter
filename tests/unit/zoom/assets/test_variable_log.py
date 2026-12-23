"""In this module are tests for the module `variable_log`."""

from typing import cast
from unittest import mock

import dagster
from sharkninja.zoom.assets import variable_log

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_variable_logs_json() -> None:
    """Tests the asset `variable_logs_json`."""
    resource = mock.Mock()
    context = dagster.build_asset_context(partition_key="2025-05-01")
    with mock.patch("sharkninja.zoom._zoom_api.SerialClient") as client:
        client.return_value.combine_smaller_result_sets.return_value = [
            {variable_log._VARIABLE_LOG_ID: 1},
            {variable_log._VARIABLE_LOG_ID: 1},
            {variable_log._VARIABLE_LOG_ID: 2},
        ]
        logs = cast(list, variable_log.variable_logs_json(context, resource))
    assert len(logs) == 2
