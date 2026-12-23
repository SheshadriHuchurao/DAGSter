"""In this module is a test for the module `queue_performance`."""

from sharkninja.zoom.assets import _common, queue_performance
from tests.unit.zoom.assets import _common as test_common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_queue_performance_pipeline() -> None:
    """Tests the asset `queue_performance_pipeline`."""
    request = test_common.PipelineTestRequest(
        pipeline_function=queue_performance.queue_performance_pipeline,
        endpoint=queue_performance._ENDPOINT,
        array_key=queue_performance._ARRAY_KEY,
        time_parameter_prefix=_common.EXIT_TIME,
        data_set_name=queue_performance._DATA_SET_NAME,
        attribute_names=queue_performance._ATTRIBUTE_NAMES,
        primary_key=queue_performance._PRIMARY_KEY,
    )
    test_common.test_pipeline_asset(request)
