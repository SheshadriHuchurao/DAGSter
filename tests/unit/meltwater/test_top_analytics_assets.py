"""Unit tests for sharkninja.meltwater.assets.top_analytics."""

import json
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

import dagster
from sharkninja.meltwater import _api, _constants
from sharkninja.meltwater.assets import top_analytics


def _context() -> dagster.OpExecutionContext:
    """An op context pinned to one partition."""
    return dagster.build_op_context(partition_key="2026-08-04")


def _search(
    search_id: str, name: str = "MCP_Brand_Owned_Shark_EN"
) -> dict[str, str]:
    """One normalized saved-search record."""
    return {_constants.ID_COLUMN: search_id, _constants.NAME_COLUMN: name}


class TestTopAnalyticsFetch:
    """The fetch asset guards its inputs before spending any call."""

    @patch("sharkninja.meltwater._api.fetch_top_analytics")
    def test_budget_check_sizes_the_whole_run(
        self, mock_fetch: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The guard counts all three chains, not just this one.

        This chain runs last, so checking only its own share would let the
        earlier two spend their calls on a run that can never finish.
        """
        monkeypatch.setattr(_constants, "ANALYTICS_SEARCH_IDS", ("1",))
        monkeypatch.setenv(_constants.API_KEY_ENV_VAR, "token")
        mock_fetch.return_value = ([], 0, {})

        with patch(
            "sharkninja.meltwater._api.check_run_budget"
        ) as mock_budget:
            top_analytics.meltwater_top_analytics(
                context=_context(), meltwater_searches=[_search("1")]
            )

        args, _ = mock_budget.call_args
        assert args[0] == 1
        # 1 discovery + 5 analytics + 20 engagement + 35 top analytics.
        assert _api.total_run_call_count(1) == (
            1
            + _api.planned_call_count(1)
            + _api.engagement_call_count(1)
            + _api.top_analytics_call_count(1)
        )


class TestTopAnalyticsToS3:
    """The S3 asset writes under its own prefix."""

    @staticmethod
    def _resource() -> tuple[MagicMock, MagicMock]:
        """A mocked S3 resource and its client."""
        client = MagicMock()
        resource = MagicMock()
        resource.get_client.return_value = client
        return resource, client

    def test_uses_its_own_prefix_not_another_chains(self) -> None:
        """A shared prefix would let one chain overwrite the other's file."""
        resource, client = self._resource()
        records: list[dict[str, Any]] = [{_constants.ID_COLUMN: "1"}]

        top_analytics.meltwater_top_analytics_file_s3(
            context=_context(), records=records, new_s3_resource=resource
        )

        _, kwargs = client.put_object.call_args
        assert kwargs["Key"].startswith(
            f"{_constants.S3_PREFIX_SEARCH_TOP_ANALYTICS}/"
        )
        assert kwargs["Key"].endswith(
            _constants.SEARCH_TOP_ANALYTICS_FILE_NAME
        )
        assert (
            _constants.S3_PREFIX_SEARCH_TOP_ANALYTICS
            != _constants.S3_PREFIX_SEARCH_ENGAGEMENT
        )
        assert json.loads(kwargs["Body"]) == records


class TestTopAnalyticsToSnowflake:
    """The load asset creates its objects then merges."""

    @patch("sharkninja.meltwater._snowflake.Client")
    def test_creates_stage_and_merges(self, mock_client: MagicMock) -> None:
        """Tables, stage, then MERGE - in that order."""
        client = mock_client.return_value
        snowflake = MagicMock()
        snowflake.get_connection.return_value.__enter__ = MagicMock()
        snowflake.get_connection.return_value.__exit__ = MagicMock()

        result = top_analytics.meltwater_top_analytics_snowflake(
            context=_context(),
            staged_file="run/search_top_analytics.json",
            snowflake=snowflake,
        )

        client.create_tables.assert_called_once()
        client.create_stage_from_env_vars.assert_called_once_with(
            _constants.S3_PREFIX_SEARCH_TOP_ANALYTICS,
            _constants.SEARCH_TOP_ANALYTICS_STAGE,
        )
        client.merge_top_analytics_into_table.assert_called_once_with(
            _constants.SEARCH_TOP_ANALYTICS_STAGE,
            "run/search_top_analytics.json",
        )
        assert isinstance(result, dagster.MaterializeResult)
