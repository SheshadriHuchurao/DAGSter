"""Unit tests for the Haus past performance asset wiring."""

import json
from unittest import mock

import pytest

import dagster
from sharkninja.haus import _constants, _past_performance_api
from sharkninja.haus.assets import past_performance


class TestHausPastPerformanceInS3:
    """The asset reads the token from its env var. It writes JSON to S3."""

    @mock.patch(
        "sharkninja.haus.assets.past_performance._past_performance_api.fetch_past_performance"
    )
    def test_uploads_fetched_records(
        self, mock_fetch: mock.MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The asset fetches with the env token and puts the file under the prefix."""
        monkeypatch.setattr(
            "sharkninja.haus._s3.constants.NEW_AWS_BUCKET", "test-bucket"
        )
        monkeypatch.setenv(_constants.PAST_PERFORMANCE_TOKEN_ENV_VAR, "tok")
        records = [{"country": "US", "product_line": "fan", "kpi": "k"}]
        mock_fetch.return_value = _past_performance_api.PastPerformance(
            records=records,
            skipped=["GB/fan"],
            failed=["US/outdoor: HTTPError 422"],
        )
        s3_resource = mock.MagicMock()

        context = dagster.build_op_context()
        relative_path = past_performance.haus_past_performance_in_s3(
            context=context, new_s3_resource=s3_resource
        )

        assert isinstance(relative_path, str)
        assert mock_fetch.call_args.kwargs["token"] == "tok"
        body, bucket, key = (
            s3_resource.get_client.return_value.upload_fileobj.call_args.args
        )
        assert bucket == "test-bucket"
        assert (
            key == f"{_constants.PAST_PERFORMANCE_S3_PREFIX}/{relative_path}"
        )
        assert relative_path.endswith(
            f"/{_constants.PAST_PERFORMANCE_FILE_NAME}"
        )
        assert json.loads(body.getvalue()) == records
        metadata = context.get_output_metadata("result")
        assert metadata is not None
        assert metadata["models_loaded_keys"].value == ["US/fan"]
        assert metadata["models_not_serving"].value == ["GB/fan"]
        assert metadata["models_failed"].value == ["US/outdoor: HTTPError 422"]

    @mock.patch(
        "sharkninja.haus.assets.past_performance._past_performance_api.fetch_past_performance"
    )
    def test_unset_token_raises(
        self, mock_fetch: mock.MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unset token env var aborts before any API call."""
        monkeypatch.delenv(
            _constants.PAST_PERFORMANCE_TOKEN_ENV_VAR, raising=False
        )

        with pytest.raises(
            RuntimeError, match=_constants.PAST_PERFORMANCE_TOKEN_ENV_VAR
        ):
            past_performance.haus_past_performance_in_s3(
                context=dagster.build_op_context(),
                new_s3_resource=mock.MagicMock(),
            )

        mock_fetch.assert_not_called()


class TestHausLoadPastPerformanceToSnowflake:
    """The asset creates the table and stage. Then it copies this run's file."""

    def test_create_stage_then_copy_this_runs_file(self) -> None:
        """create table -> stage over the prefix -> copy only this run's file."""
        file_path = "2026-12-07T11-00-00Z-run/past_performance.json"
        mock_client = mock.MagicMock()
        with mock.patch(
            "sharkninja.haus.assets.past_performance._snowflake.Client",
            return_value=mock_client,
        ):
            past_performance.haus_load_past_performance_to_snowflake(
                context=dagster.build_op_context(),
                staged_file_path=file_path,
                snowflake=mock.MagicMock(),
            )

        assert [call[0] for call in mock_client.method_calls] == [
            "create_past_performance_table",
            "create_stage_from_env_vars",
            "copy_into_past_performance_table",
        ]
        mock_client.copy_into_past_performance_table.assert_called_once_with(
            _constants.PAST_PERFORMANCE_STAGE, file_path
        )
