"""In this module are tests for the module `voice_call`."""

from typing import cast
from unittest import mock

import dagster
from sharkninja.zoom import _zoom_api
from sharkninja.zoom.assets import _common, voice_call
from tests.unit import _utils

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_voice_calls_json() -> None:
    """Tests the asset `voice_calls_json`."""
    resource = mock.Mock()
    date = "2024-07-04"
    context = dagster.build_asset_context(partition_key=date)
    with mock.patch("sharkninja.zoom._zoom_api.SerialClient") as client:
        client.return_value.combine_smaller_result_sets.return_value = [
            {
                _common.ENGAGEMENT_ID: 1,
                voice_call._END_TIME: "2024-07-04T00:50:38.00Z",
            },
            {
                _common.ENGAGEMENT_ID: 2,
                voice_call._END_TIME: "2024-07-04T01:30:00.00Z",
            },
            {
                _common.ENGAGEMENT_ID: 3,
                voice_call._END_TIME: "2024-07-04T02:02:00.00Z",
            },
        ]
        voice_calls = cast(
            list, voice_call.voice_calls_json(context, resource)
        )
    assert len(voice_calls) == 3
    client.return_value.combine_smaller_result_sets.assert_called_once_with(
        _zoom_api.ResultSetRequest(
            endpoint="/contact_center/voice_calls",
            array_key="voice_calls",
            time_range=_zoom_api.TimeRange.for_day(date),
        )
    )


def test_voice_calls_table() -> None:
    """Tests the asset `voice_calls_table`."""
    context = dagster.build_asset_context(partition_key="2025-02-28")
    context.log.metadata["job_name"] = "a_job"
    context.log.metadata["op_name"] = "an_op"
    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()
    voice_call.voice_calls_table(context, s3_resource, snowflake_resource)
    extractor = _utils.SQLStatementExtractor.from_mock_db_resource(
        snowflake_resource
    )
    assert extractor.get(3).startswith(
        "CREATE TABLE IF NOT EXISTS voice_calls"
    )
    assert extractor.get(5).startswith("COPY INTO voice_calls")


def test_recordings_duplicates_removed() -> None:
    """Tests the asset `recordings_duplicates_removed`."""
    context = dagster.build_asset_context(partition_key="2025-02-11")
    s3_resource = mock.MagicMock()
    snowflake_resource = mock.MagicMock()
    voice_call.voice_calls_duplicates_removed(
        context, s3_resource, snowflake_resource
    )
    extractor = _utils.SQLStatementExtractor.from_mock_db_resource(
        snowflake_resource
    )
    statement = extractor.get(0)
    assert "TO_DATE('2025-02-11')" in statement
    assert "INSERT INTO voice_calls" in statement
