"""Unit tests for the Haus asset wiring.

Pins the table/stage/prefix constants and the create -> stage -> merge
ordering so a copy-paste error from a sibling pipeline is caught, and confirms
credentials flow only from env vars into the API call (never logged).
"""

import json
from unittest.mock import MagicMock, patch

import pytest

import dagster
from sharkninja.haus import _constants
from sharkninja.haus.assets.experiments import (
    haus_experiments_fetch,
    haus_experiments_in_s3,
    haus_experiments_snowflake_stage,
    haus_load_experiments_to_snowflake,
)


class TestHausExperimentsFetch:
    """Credentials are read from env vars by NAME and forwarded to the API."""

    @patch("sharkninja.haus.assets.experiments._api.fetch_experiments")
    @patch("sharkninja.haus.assets.experiments.dagster.EnvVar")
    def test_forwards_env_credentials_and_const_org_id(
        self, mock_envvar: MagicMock, mock_fetch: MagicMock
    ) -> None:
        """token_id / token_secret come from env vars; org_id from the constant."""
        mock_envvar.return_value.get_value.side_effect = ["tid", "tsecret"]
        mock_fetch.return_value = [{"experiment_id": "1"}]

        result = haus_experiments_fetch(context=dagster.build_op_context())

        _, kwargs = mock_fetch.call_args
        assert kwargs["token_id"] == "tid"
        assert kwargs["token_secret"] == "tsecret"
        assert kwargs["org_id"] == _constants.ORG_ID
        # The asset returns the in-memory records (no local file).
        assert result == [{"experiment_id": "1"}]

    @patch("sharkninja.haus.assets.experiments._api.fetch_experiments")
    @patch("sharkninja.haus.assets.experiments.dagster.EnvVar")
    def test_unset_env_var_raises(
        self, mock_envvar: MagicMock, mock_fetch: MagicMock
    ) -> None:
        """An unset (empty) credential env var aborts before any API call."""
        mock_envvar.return_value.get_value.return_value = None

        with pytest.raises(RuntimeError, match=_constants.TOKEN_ID_ENV_VAR):
            haus_experiments_fetch(context=dagster.build_op_context())

        mock_fetch.assert_not_called()


class TestHausExperimentsInS3:
    """Uploads the records to S3 as JSON via upload_fileobj (no local file)."""

    def _make_s3_resource(self) -> MagicMock:
        s3_resource = MagicMock()
        s3_resource.get_client.return_value = MagicMock()
        return s3_resource

    def test_returns_timestamped_relative_path(self) -> None:
        """Returns the run's file path relative to the stage (<run-ts>/<file>)."""
        result = haus_experiments_in_s3(
            context=dagster.build_op_context(),
            haus_experiments_fetch=[{"experiment_id": "1"}],
            new_s3_resource=self._make_s3_resource(),
        )
        assert isinstance(result, str)
        # e.g. "2026-06-30T10-15-00Z/experiments.json"
        assert result.endswith(f"/{_constants.EXPERIMENTS_FILE_NAME}")
        assert "/" in result and not result.startswith("/")

    def test_upload_under_timestamped_prefix(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Each run writes a distinct S3_PREFIX/<run-ts>/<file> object."""
        monkeypatch.setattr(
            "sharkninja.haus._s3.constants.NEW_AWS_BUCKET", "test-bucket"
        )
        s3_resource = self._make_s3_resource()
        s3_client = s3_resource.get_client()
        records = [{"experiment_id": "1", "experiment_results": None}]

        relative_path = haus_experiments_in_s3(
            context=dagster.build_op_context(),
            haus_experiments_fetch=records,
            new_s3_resource=s3_resource,
        )

        body, bucket, key = s3_client.upload_fileobj.call_args.args
        assert bucket == "test-bucket"
        # Key is prefix + the returned run-specific relative path.
        assert key == f"{_constants.S3_PREFIX}/{relative_path}"
        assert key.startswith(f"{_constants.S3_PREFIX}/")
        assert key.endswith(f"/{_constants.EXPERIMENTS_FILE_NAME}")
        # Body is the records serialized to JSON - no local file involved.
        assert json.loads(body.getvalue()) == records
        s3_client.upload_file.assert_not_called()


class TestHausSnowflakeStage:
    """create_table runs before the stage is created."""

    def test_create_table_then_stage(self) -> None:
        """create_table is called, then the stage over S3_PREFIX."""
        call_order: list[str] = []
        mock_client = MagicMock()
        mock_client.create_table.side_effect = lambda: call_order.append(
            "create"
        )
        mock_client.create_stage_from_env_vars.side_effect = (
            lambda *_: call_order.append("stage")
        )

        with patch(
            "sharkninja.haus.assets.experiments._snowflake.Client",
            return_value=mock_client,
        ):
            result = haus_experiments_snowflake_stage(
                context=dagster.build_op_context(),
                snowflake=MagicMock(),
            )

        assert call_order == ["create", "stage"]
        assert result == _constants.EXPERIMENTS_STAGE
        # Stage spans the whole prefix, regardless of the per-run file path.
        stage_args = mock_client.create_stage_from_env_vars.call_args[0]
        assert stage_args == (
            _constants.S3_PREFIX,
            _constants.EXPERIMENTS_STAGE,
        )


class TestHausLoadToSnowflake:
    """copy_into_table receives the stage and this run's file path."""

    def test_copy_called_with_stage_and_file(self) -> None:
        """copy_into_table targets the upstream stage + this run's file only."""
        file_path = "2026-06-30T10-15-00Z/experiments.json"
        mock_client = MagicMock()
        with patch(
            "sharkninja.haus.assets.experiments._snowflake.Client",
            return_value=mock_client,
        ):
            haus_load_experiments_to_snowflake(
                context=dagster.build_op_context(),
                haus_experiments_snowflake_stage=(
                    _constants.EXPERIMENTS_STAGE
                ),
                haus_experiments_in_s3=file_path,
                snowflake=MagicMock(),
            )

        mock_client.copy_into_table.assert_called_once_with(
            _constants.EXPERIMENTS_STAGE, file_path
        )
