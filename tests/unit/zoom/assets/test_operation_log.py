"""In this module is a test for the module `operation_log`."""

from sharkninja.zoom import _constants
from sharkninja.zoom.assets import operation_log
from tests.unit.zoom.assets import _common as test_common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_operation_log_pipeline() -> None:
    """Tests the asset `operation_log_pipeline`."""
    request = test_common.PipelineTestRequest(
        pipeline_function=operation_log.operation_log_pipeline,
        endpoint=operation_log._ENDPOINT,
        array_key=operation_log._DATA_SET_NAME,
        time_parameter_prefix="",
        data_set_name=operation_log._DATA_SET_NAME,
        attribute_names=operation_log._ATTRIBUTE_NAMES,
        primary_key=(operation_log._OPERATION_LOG_ID,),
        page_size=_constants.MaxPageSize.MEDIUM,
        start_end_equal=True,
    )
    test_common.test_pipeline_asset(request)
