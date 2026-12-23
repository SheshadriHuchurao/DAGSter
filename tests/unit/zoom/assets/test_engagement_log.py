"""In this module are tests for the module `engagement_log`."""

from sharkninja.zoom.assets import _common, engagement_log
from tests.unit.zoom.assets import _common as test_common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_engagement_log_pipeline() -> None:
    """Tests the asset `engagement_log_pipeline`."""
    request = test_common.PipelineTestRequest(
        pipeline_function=engagement_log.engagement_log_pipeline,
        endpoint="/contact_center/analytics/log/historical/engagement",
        array_key="engagement_logs",
        time_parameter_prefix=_common.END_TIME,
        data_set_name=engagement_log._DATA_SET_NAME,
        attribute_names=engagement_log._ATTRIBUTE_NAMES,
    )
    test_common.test_pipeline_asset(request)
