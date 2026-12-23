"""In this module are tests for the module `survey`."""

from unittest import mock

import pytest

import dagster
from sharkninja.zoom.assets import _common, survey
from tests.unit import _utils

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_survey_api_responses() -> None:
    """Tests the asset `survey_api_responses`."""
    context = dagster.build_asset_context(partition_key="2026-11-05")
    resource = mock.Mock()
    engagement_ids = ["uno"]
    with mock.patch("sharkninja.zoom._zoom_api.ParallelClient") as client:
        client.return_value.get_specific_entity_info.return_value = []
        responses = survey.survey_api_responses(
            context, resource, engagement_ids
        )
    client.assert_called_once_with(
        resource, survey._ENDPOINT_TEMPLATE, _common.ENGAGEMENT_ID
    )
    client.return_value.get_specific_entity_info.assert_called_once_with(
        engagement_ids
    )
    assert (
        responses == client.return_value.get_specific_entity_info.return_value
    )


def test_survey_api_responses_rejects_unexpected_field() -> None:
    """Tests the failure on an unexpected response field."""
    context = dagster.build_asset_context(partition_key="2026-11-05")
    resource = mock.Mock()
    engagement_ids = ["uno"]
    response = {
        _common.ENGAGEMENT_ID: "uno",
        "unexpected_field": "unexpected_value",
    }
    with mock.patch("sharkninja.zoom._zoom_api.ParallelClient") as client:
        client.return_value.get_specific_entity_info.return_value = [response]
        with pytest.raises(RuntimeError, match="Unexpected field"):
            survey.survey_api_responses(context, resource, engagement_ids)


def test_surveys_table() -> None:
    """Tests the asset `surveys_table`."""
    context = dagster.build_asset_context(partition_key="2025-02-28")
    context.log.metadata["job_name"] = "a_job"
    context.log.metadata["op_name"] = "an_op"
    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()
    survey.surveys_table(context, s3_resource, snowflake_resource)
    extractor = _utils.SQLStatementExtractor.from_mock_db_resource(
        snowflake_resource
    )
    assert extractor.get(3).startswith("CREATE TABLE IF NOT EXISTS surveys")
    assert extractor.get(5).startswith("CREATE OR REPLACE TABLE surveys_batch")
    assert extractor.get(6).startswith("COPY INTO surveys_batch")
    assert "SHOW TERSE PRIMARY KEYS IN TABLE" in extractor.get(7)
    assert "information_schema.columns" in extractor.get(8)
    assert extractor.get(9).startswith("MERGE INTO surveys")
