"""Unit tests for the Meltwater analytics asset chain.

Pins the configured-subset selection, the budget guard running before any
fan-out, and the single-MERGE load that makes a partition reload idempotent.
"""

import json
from unittest.mock import MagicMock, patch

import pytest

import dagster
from sharkninja.meltwater import _constants
from sharkninja.meltwater.assets.analytics import (
    meltwater_analytics,
    meltwater_analytics_file_s3,
    meltwater_analytics_snowflake,
)

_PARTITION = "2026-07-29"


def _context() -> dagster.OpExecutionContext:
    """An op context bound to a fixed partition."""
    return dagster.build_op_context(partition_key=_PARTITION)


def _snowflake_resource() -> MagicMock:
    """A mock SnowflakeResource yielding a mock connection."""
    resource = MagicMock()
    resource.get_connection.return_value.__enter__.return_value = MagicMock()
    resource.get_connection.return_value.__exit__.return_value = False
    return resource


class TestMeltwaterSearchAnalyticsFetch:
    """Credential handling, the configured subset, and the budget guard."""

    @patch.object(_constants, "ANALYTICS_SEARCH_IDS", ("1",))
    @patch("sharkninja.meltwater.assets.analytics._api")
    @patch("sharkninja.meltwater.assets._common._api")
    @patch("sharkninja.meltwater.assets._common.dagster.EnvVar")
    def test_pulls_only_the_configured_searches(
        self,
        mock_envvar: MagicMock,
        mock_targets_api: MagicMock,
        mock_api: MagicMock,
    ) -> None:
        """The fan-out covers the configured ids, not every saved search.

        Target selection and the credential live in _common, shared with the
        engagement chain, so both modules' _api are patched here.
        """
        mock_envvar.return_value.get_value.return_value = "a-token"
        mock_targets_api.select_analytics_targets.return_value = [
            {_constants.ID_COLUMN: "1"}
        ]
        mock_api.fetch_search_summaries.return_value = ([], 0, {})
        all_searches = [{_constants.ID_COLUMN: str(i)} for i in range(50)]

        meltwater_analytics(
            context=_context(), meltwater_searches=all_searches
        )

        args = mock_targets_api.select_analytics_targets.call_args[0]
        assert args[0] == all_searches
        assert args[1] == ("1",)
        # The API is handed the selected subset, not the full list.
        assert mock_api.fetch_search_summaries.call_args[1]["searches"] == [
            {_constants.ID_COLUMN: "1"}
        ]

    @patch.object(_constants, "ANALYTICS_SEARCH_IDS", ())
    @patch("sharkninja.meltwater.assets.analytics._api")
    @patch("sharkninja.meltwater.assets.analytics.dagster.EnvVar")
    def test_empty_configuration_raises_rather_than_pulling_everything(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """No configured ids is a configuration error, not a silent no-op.

        Falling back to every saved search would need thousands of calls
        against a 500/day cap.
        """
        mock_envvar.return_value.get_value.return_value = "a-token"

        with pytest.raises(RuntimeError, match="ANALYTICS_SEARCH_IDS"):
            meltwater_analytics(
                context=_context(),
                meltwater_searches=[{_constants.ID_COLUMN: "1"}],
            )

        mock_api.fetch_search_summaries.assert_not_called()

    @patch.object(_constants, "ANALYTICS_SEARCH_IDS", ("1",))
    @patch("sharkninja.meltwater.assets.analytics._api")
    @patch("sharkninja.meltwater.assets.analytics.dagster.EnvVar")
    def test_checks_the_budget_against_the_selected_subset(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """The guard sizes on what will be fetched, plus the discovery call."""
        mock_envvar.return_value.get_value.return_value = "a-token"
        mock_api.select_analytics_targets.return_value = [
            {_constants.ID_COLUMN: "1"}
        ]
        mock_api.fetch_search_summaries.return_value = ([], 0, {})

        meltwater_analytics(
            context=_context(),
            meltwater_searches=[
                {_constants.ID_COLUMN: str(i)} for i in range(50)
            ],
        )

        # Sized on the one selected search, not all 50 that exist.
        args = mock_api.check_run_budget.call_args[0]
        assert args[0] == 1

    @patch.object(_constants, "ANALYTICS_SEARCH_IDS", ("1",))
    @patch("sharkninja.meltwater.assets.analytics._api")
    @patch("sharkninja.meltwater.assets.analytics.dagster.EnvVar")
    def test_budget_failure_prevents_any_fetch(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """An over-budget run makes zero analytics calls rather than part-loading."""
        mock_envvar.return_value.get_value.return_value = "a-token"
        mock_api.select_analytics_targets.return_value = [
            {_constants.ID_COLUMN: "1"}
        ]
        mock_api.check_run_budget.side_effect = RuntimeError("over budget")

        with pytest.raises(RuntimeError, match="over budget"):
            meltwater_analytics(
                context=_context(),
                meltwater_searches=[{_constants.ID_COLUMN: "1"}],
            )

        mock_api.fetch_search_summaries.assert_not_called()

    @patch.object(_constants, "ANALYTICS_SEARCH_IDS", ("1",))
    @patch("sharkninja.meltwater.assets.analytics._api")
    @patch("sharkninja.meltwater.assets.analytics.dagster.EnvVar")
    def test_unset_env_var_raises_before_any_call(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """An unset token aborts before the budget check or any request."""
        mock_envvar.return_value.get_value.return_value = None

        with pytest.raises(RuntimeError, match=_constants.API_KEY_ENV_VAR):
            meltwater_analytics(
                context=_context(),
                meltwater_searches=[{_constants.ID_COLUMN: "1"}],
            )

        mock_api.fetch_search_summaries.assert_not_called()

    @patch.object(_constants, "ANALYTICS_SEARCH_IDS", ("1",))
    @patch("sharkninja.meltwater.assets.analytics._api")
    @patch("sharkninja.meltwater.assets.analytics.dagster.EnvVar")
    def test_passes_the_partition_key_as_report_date(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """The partition key is the report date sent to the API."""
        mock_envvar.return_value.get_value.return_value = "a-token"
        mock_api.select_analytics_targets.return_value = [
            {_constants.ID_COLUMN: "1"}
        ]
        mock_api.fetch_search_summaries.return_value = ([{"x": 1}], 5, {})

        result = meltwater_analytics(
            context=_context(),
            meltwater_searches=[{_constants.ID_COLUMN: "1"}],
        )

        kwargs = mock_api.fetch_search_summaries.call_args[1]
        assert kwargs["report_date"] == _PARTITION
        assert kwargs["api_key"] == "a-token"
        assert result == [{"x": 1}]


class TestMeltwaterSearchAnalyticsEdgeCases:
    """Failure modes that would otherwise pass silently."""

    @patch.object(_constants, "ANALYTICS_SEARCH_IDS", ("1", "2"))
    @patch("sharkninja.meltwater.assets.analytics._api")
    @patch("sharkninja.meltwater.assets.analytics.dagster.EnvVar")
    def test_no_configured_search_resolves_raises(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """Every configured search missing is a failure, not a no-op run.

        Without this the run would plan zero calls, upsert nothing, and report
        success while the partition silently kept whatever it already held.
        """
        mock_envvar.return_value.get_value.return_value = "a-token"
        mock_api.select_analytics_targets.return_value = []
        with pytest.raises(RuntimeError, match="None of the 2 configured"):
            meltwater_analytics(
                context=_context(),
                meltwater_searches=[{_constants.ID_COLUMN: "99"}],
            )
        mock_api.fetch_search_summaries.assert_not_called()

    @patch.object(_constants, "ANALYTICS_SEARCH_IDS", ("1", "2"))
    @patch("sharkninja.meltwater.assets.analytics._api")
    @patch("sharkninja.meltwater.assets.analytics.dagster.EnvVar")
    def test_a_partial_resolve_still_proceeds(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """One of two searches missing warns but does not abort.

        Zero resolving means something systemic; one missing is a single
        deleted search, already logged at warning by the selection helper.
        """
        mock_envvar.return_value.get_value.return_value = "a-token"
        mock_api.select_analytics_targets.return_value = [
            {_constants.ID_COLUMN: "1"}
        ]
        mock_api.fetch_search_summaries.return_value = ([{"x": 1}], 5, {})
        result = meltwater_analytics(
            context=_context(),
            meltwater_searches=[{_constants.ID_COLUMN: "1"}],
        )
        assert result == [{"x": 1}]

    @patch.object(_constants, "ANALYTICS_SEARCH_IDS", ("1",))
    @patch("sharkninja.meltwater.assets.analytics._api")
    @patch("sharkninja.meltwater.assets.analytics.dagster.EnvVar")
    def test_empty_upstream_search_list_raises(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """An empty account cannot satisfy a configured id, so the run fails."""
        mock_envvar.return_value.get_value.return_value = "a-token"
        mock_api.select_analytics_targets.return_value = []
        with pytest.raises(RuntimeError, match="visible to this Meltwater"):
            meltwater_analytics(context=_context(), meltwater_searches=[])

    @patch.object(_constants, "ANALYTICS_SEARCH_IDS", ("1",))
    @patch("sharkninja.meltwater.assets.analytics._api")
    @patch("sharkninja.meltwater.assets.analytics.dagster.EnvVar")
    def test_missing_rate_limit_header_does_not_break_metadata(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """Metadata degrades gracefully when the header is absent."""
        mock_envvar.return_value.get_value.return_value = "a-token"
        mock_api.select_analytics_targets.return_value = [
            {_constants.ID_COLUMN: "1"}
        ]
        mock_api.fetch_search_summaries.return_value = ([{"x": 1}], 5, {})
        assert meltwater_analytics(
            context=_context(),
            meltwater_searches=[{_constants.ID_COLUMN: "1"}],
        ) == [{"x": 1}]


class TestMeltwaterSearchAnalyticsInS3:
    """Records are uploaded under the analytics prefix."""

    def test_uploads_under_the_analytics_prefix(self) -> None:
        """The key sits under the module's analytics S3 prefix."""
        client = MagicMock()
        resource = MagicMock()
        resource.get_client.return_value = client
        records = [{_constants.COUNTRY_SCOPE_COLUMN: "US"}]

        meltwater_analytics_file_s3(
            context=_context(),
            records=records,
            new_s3_resource=resource,
        )

        _, kwargs = client.put_object.call_args
        assert kwargs["Key"].startswith(
            f"{_constants.S3_PREFIX_SEARCH_ANALYTICS}/"
        )
        assert kwargs["Key"].endswith(_constants.SEARCH_ANALYTICS_FILE_NAME)
        assert json.loads(kwargs["Body"]) == records


class TestMeltwaterLoadSearchAnalyticsToSnowflake:
    """A single MERGE keeps a partition reload idempotent."""

    @patch("sharkninja.meltwater.assets.analytics._snowflake.Client")
    def test_upserts_in_one_statement_with_no_delete(
        self, mock_client_cls: MagicMock
    ) -> None:
        """The load is one MERGE, with no separate delete of the partition.

        A delete and a load commit independently, so a failure between the two
        would leave the partition empty rather than stale. Asserting on the
        full call list rather than on the MERGE alone is what makes this a
        regression guard: reintroducing a delete fails the test.
        """
        client = mock_client_cls.return_value

        meltwater_analytics_snowflake(
            context=_context(),
            staged_file="run-ts/search_analytics.json",
            snowflake=_snowflake_resource(),
        )

        assert [name for name, _, _ in client.mock_calls] == [
            "create_tables",
            "create_stage_from_env_vars",
            "merge_analytics_into_table",
        ]
        client.merge_analytics_into_table.assert_called_once_with(
            _constants.SEARCH_ANALYTICS_STAGE,
            "run-ts/search_analytics.json",
        )

    @patch("sharkninja.meltwater.assets.analytics._snowflake.Client")
    def test_reports_staged_file_and_report_date(
        self, mock_client_cls: MagicMock
    ) -> None:
        """Materialization metadata records what landed."""
        mock_client_cls.return_value.merge_analytics_into_table.return_value = (
            None
        )

        result = meltwater_analytics_snowflake(
            context=_context(),
            staged_file="run-ts/search_analytics.json",
            snowflake=_snowflake_resource(),
        )

        assert isinstance(result, dagster.MaterializeResult)
        assert result.metadata == {
            "staged_file": "run-ts/search_analytics.json",
            "report_date": _PARTITION,
        }
