"""In this module is a test for the module `journey`."""

from sharkninja.zoom.assets import journey
from tests.unit.zoom.assets import _common as test_common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_journey_pipeline() -> None:
    """Tests the asset `journey_pipeline`."""
    request = test_common.PipelineTestRequest(
        pipeline_function=journey.journey_pipeline,
        endpoint=journey._ENDPOINT,
        array_key=journey._ARRAY_KEY,
        data_set_name=journey._DATA_SET_NAME,
        attribute_names=journey._ATTRIBUTE_NAMES,
    )
    test_common.test_pipeline_asset(request)
