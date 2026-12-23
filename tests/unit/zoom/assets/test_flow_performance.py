"""In this module are tests for the module `flow_performance`."""

from sharkninja.zoom.assets import _common, flow_performance
from tests.unit.zoom.assets import _common as test_common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_flow_performance_pipeline() -> None:
    """Tests the asset `flow_performance_pipeline`."""
    request = test_common.PipelineTestRequest(
        pipeline_function=flow_performance.flow_performance_pipeline,
        endpoint="/contact_center/analytics/dataset/historical/flow_performance",
        array_key="flows",
        time_parameter_prefix=_common.EXIT_TIME,
        data_set_name=flow_performance._DATA_SET_NAME,
        attribute_names=flow_performance._ATTRIBUTE_NAMES,
        primary_key=flow_performance._PRIMARY_KEY,
    )
    test_common.test_pipeline_asset(request)
