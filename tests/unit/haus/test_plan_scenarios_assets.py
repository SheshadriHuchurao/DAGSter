"""Unit tests for the Haus plan scenarios asset wiring."""

import json
from unittest import mock

import pytest

import dagster
from sharkninja.haus import _constants, _plans_api
from sharkninja.haus.assets import plan_scenarios


class TestHausPlanScenariosInS3:
    """The asset reads the token from its env var. It writes JSON to S3."""

    @mock.patch(
        "sharkninja.haus.assets.plan_scenarios._plans_api.fetch_plan_scenarios"
    )
    def test_uploads_fetched_scenarios(
        self, mock_fetch: mock.MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The asset fetches with the env token and puts the file under the prefix."""
        monkeypatch.setattr(
            "sharkninja.haus._s3.constants.NEW_AWS_BUCKET", "test-bucket"
        )
        monkeypatch.setenv(_constants.PLANS_TOKEN_ENV_VAR, "tok")
        records = [
            {
                "country": "US",
                "product_line": "air_fryer",
                "scenario": {"total_budget": 1},
            }
        ]
        mock_fetch.return_value = _plans_api.PlanScenarios(
            records=records,
            skipped=["GB/fan"],
            failed=["GB/corded: HTTPError"],
        )
        s3_resource = mock.MagicMock()

        context = dagster.build_op_context()
        relative_path = plan_scenarios.haus_plan_scenarios_in_s3(
            context=context, new_s3_resource=s3_resource
        )

        assert isinstance(relative_path, str)
        assert mock_fetch.call_args.kwargs["token"] == "tok"
        body, bucket, key = (
            s3_resource.get_client.return_value.upload_fileobj.call_args.args
        )
        assert bucket == "test-bucket"
        assert key == f"{_constants.PLAN_SCENARIOS_S3_PREFIX}/{relative_path}"
        assert relative_path.endswith(
            f"/{_constants.PLAN_SCENARIOS_FILE_NAME}"
        )
        assert json.loads(body.getvalue()) == records
        # Skipped and failed models are visible on the asset, not just in logs.
        metadata = context.get_output_metadata("result")
        assert metadata is not None
        assert metadata["models_loaded"] == 1
        assert metadata["models_loaded_keys"].value == ["US/air_fryer"]
        assert metadata["models_not_serving"].value == ["GB/fan"]
        assert metadata["models_failed"].value == ["GB/corded: HTTPError"]

    @mock.patch(
        "sharkninja.haus.assets.plan_scenarios._plans_api.fetch_plan_scenarios"
    )
    def test_unset_token_raises(
        self, mock_fetch: mock.MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unset token env var aborts before any API call."""
        monkeypatch.delenv(_constants.PLANS_TOKEN_ENV_VAR, raising=False)

        with pytest.raises(RuntimeError, match=_constants.PLANS_TOKEN_ENV_VAR):
            plan_scenarios.haus_plan_scenarios_in_s3(
                context=dagster.build_op_context(),
                new_s3_resource=mock.MagicMock(),
            )

        mock_fetch.assert_not_called()


class TestHausLoadPlanScenariosToSnowflake:
    """The asset creates the table and stage. Then it copies this run's file."""

    def test_create_stage_then_copy_this_runs_file(self) -> None:
        """create table -> stage over the prefix -> copy only this run's file."""
        file_path = "2026-11-23T11-00-00Z-run/plan_scenarios.json"
        mock_client = mock.MagicMock()
        with mock.patch(
            "sharkninja.haus.assets.plan_scenarios._snowflake.Client",
            return_value=mock_client,
        ):
            plan_scenarios.haus_load_plan_scenarios_to_snowflake(
                context=dagster.build_op_context(),
                staged_file_path=file_path,
                snowflake=mock.MagicMock(),
            )

        assert [call[0] for call in mock_client.method_calls] == [
            "create_plan_scenarios_table",
            "create_stage_from_env_vars",
            "copy_into_plan_scenarios_table",
        ]
        mock_client.create_stage_from_env_vars.assert_called_once_with(
            _constants.PLAN_SCENARIOS_S3_PREFIX,
            _constants.PLAN_SCENARIOS_STAGE,
        )
        mock_client.copy_into_plan_scenarios_table.assert_called_once_with(
            _constants.PLAN_SCENARIOS_STAGE, file_path
        )
