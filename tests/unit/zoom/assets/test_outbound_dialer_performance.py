"""In this module is a test for the module `outbound_dialer_performance`."""

from sharkninja.zoom.assets import _common, outbound_dialer_performance
from tests.unit.zoom.assets import _common as test_common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_outbound_dialer_performance_pipeline() -> None:
    """Tests the asset `outbound_dialer_performance_pipeline`."""
    request = test_common.PipelineTestRequest(
        pipeline_function=outbound_dialer_performance.outbound_dialer_performance_pipeline,
        endpoint=outbound_dialer_performance._ENDPOINT,
        array_key=outbound_dialer_performance._ARRAY_KEY,
        time_parameter_prefix=_common.END_TIME,
        data_set_name=outbound_dialer_performance._DATA_SET_NAME,
        attribute_names=outbound_dialer_performance._ATTRIBUTE_NAMES,
        primary_key=outbound_dialer_performance._PRIMARY_KEY,
    )
    test_common.test_pipeline_asset(request)
