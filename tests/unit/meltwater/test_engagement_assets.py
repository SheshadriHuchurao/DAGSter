"""Unit tests for sharkninja.meltwater.assets.engagement."""

import json
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

import dagster
from sharkninja.meltwater import _api, _constants
from sharkninja.meltwater.assets.engagement import (
    meltwater_engagement,
    meltwater_engagement_file_s3,
    meltwater_engagement_snowflake,
)


def _context() -> dagster.OpExecutionContext:
    """An op context pinned to one partition."""
    return dagster.build_op_context(partition_key="2026-08-04")


def _search(search_id: str, name: str = "MCP_Brand_Owned_Shark_EN") -> dict:
    """One normalized saved-search record."""
    return {_constants.ID_COLUMN: search_id, _constants.NAME_COLUMN: name}


class TestEngagementFetch:
    """The fetch asset guards its inputs before spending any call."""

    @patch("sharkninja.meltwater._api.fetch_engagement_summaries")
    def test_returns_records_and_reports_metadata(
        self, mock_fetch: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The asset passes through records and records the call count."""
        monkeypatch.setattr(_constants, "ANALYTICS_SEARCH_IDS", ("1",))
        monkeypatch.setenv(_constants.API_KEY_ENV_VAR, "token")
        records = [{_constants.ID_COLUMN: "1"}]
        mock_fetch.return_value = (
            records,
            20,
            {"RateLimit-Day-Remaining": "400"},
        )

        result = meltwater_engagement(
            context=_context(), meltwater_searches=[_search("1")]
        )

        assert result == records
        assert mock_fetch.call_args.kwargs["report_date"] == "2026-08-04"

    @patch("sharkninja.meltwater._api.fetch_engagement_summaries")
    def test_budget_check_charges_the_calls_already_spent(
        self, mock_fetch: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The guard sizes the whole run, not just engagement's share.

        Analytics runs first and spends its calls whatever happens here, so
        checking only engagement's share would let a run that cannot fit
        burn quota every day and never produce engagement data.
        """
        monkeypatch.setattr(_constants, "ANALYTICS_SEARCH_IDS", ("1",))
        monkeypatch.setenv(_constants.API_KEY_ENV_VAR, "token")
        mock_fetch.return_value = ([], 0, {})

        with patch(
            "sharkninja.meltwater._api.check_run_budget"
        ) as mock_budget:
            meltwater_engagement(
                context=_context(), meltwater_searches=[_search("1")]
            )

        args, _ = mock_budget.call_args
        assert args[0] == 1
        # The same call analytics makes, so whichever runs first fails.
        assert _api.total_run_call_count(1) == (
            1
            + _api.planned_call_count(1)
            + _api.engagement_call_count(1)
            + _api.top_analytics_call_count(1)
        )


class TestEngagementToS3:
    """The S3 asset writes under its own prefix."""

    @staticmethod
    def _resource() -> tuple[MagicMock, MagicMock]:
        """A mocked S3 resource and its client."""
        client = MagicMock()
        resource = MagicMock()
        resource.get_client.return_value = client
        return resource, client

    def test_uses_the_engagement_prefix_not_the_analytics_one(self) -> None:
        """A shared prefix would let one chain overwrite the other's file."""
        resource, client = self._resource()
        records: list[dict[str, Any]] = [{_constants.ID_COLUMN: "1"}]

        meltwater_engagement_file_s3(
            context=_context(), records=records, new_s3_resource=resource
        )

        _, kwargs = client.put_object.call_args
        assert kwargs["Key"].startswith(
            f"{_constants.S3_PREFIX_SEARCH_ENGAGEMENT}/"
        )
        assert kwargs["Key"].endswith(_constants.SEARCH_ENGAGEMENT_FILE_NAME)
        assert (
            _constants.S3_PREFIX_SEARCH_ENGAGEMENT
            != _constants.S3_PREFIX_SEARCH_ANALYTICS
        )
        assert json.loads(kwargs["Body"]) == records


class TestEngagementToSnowflake:
    """The load asset creates its objects then merges."""

    @patch("sharkninja.meltwater._snowflake.Client")
    def test_creates_stage_and_merges(self, mock_client: MagicMock) -> None:
        """Tables, stage, then MERGE - in that order."""
        client = mock_client.return_value
        snowflake = MagicMock()
        snowflake.get_connection.return_value.__enter__ = MagicMock()
        snowflake.get_connection.return_value.__exit__ = MagicMock()

        result = meltwater_engagement_snowflake(
            context=_context(),
            staged_file="run/search_engagement.json",
            snowflake=snowflake,
        )

        client.create_tables.assert_called_once()
        client.create_stage_from_env_vars.assert_called_once_with(
            _constants.S3_PREFIX_SEARCH_ENGAGEMENT,
            _constants.SEARCH_ENGAGEMENT_STAGE,
        )
        client.merge_engagement_into_table.assert_called_once_with(
            _constants.SEARCH_ENGAGEMENT_STAGE,
            "run/search_engagement.json",
        )
        assert isinstance(result, dagster.MaterializeResult)
