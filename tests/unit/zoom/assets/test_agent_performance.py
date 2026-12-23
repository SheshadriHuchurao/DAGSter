"""In this module are tests for the module `agent_performance`."""

from sharkninja.zoom.assets import _common, agent_performance
from tests.unit.zoom.assets import _common as test_common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_agent_performance_pipeline() -> None:
    """Tests the asset `agent_performance_pipeline`."""
    request = test_common.PipelineTestRequest(
        pipeline_function=agent_performance.agent_performance_pipeline,
        endpoint="/contact_center/analytics/dataset/historical/agent_performance",
        array_key="users",
        time_parameter_prefix=_common.END_TIME,
        data_set_name=agent_performance._DATA_SET_NAME,
        attribute_names=agent_performance._ATTRIBUTE_NAMES,
        primary_key=agent_performance._PRIMARY_KEY,
    )
    test_common.test_pipeline_asset(request)
