"""Unit tests for the Meltwater saved-search asset chain.

Pins that the dataset stays unfiltered, that the credential flows only from an
env var into the API call, and the create -> stage -> load ordering.
"""

import json
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.meltwater import _constants
from sharkninja.meltwater.assets import _upload
from sharkninja.meltwater.assets.searches import (
    meltwater_searches,
    meltwater_searches_file_s3,
    meltwater_searches_snowflake,
)

_PARTITION = "2026-07-29"


def _context() -> dagster.OpExecutionContext:
    """An op context bound to a fixed partition."""
    return dagster.build_op_context(partition_key=_PARTITION)


def _snowflake_resource() -> tuple[MagicMock, MagicMock]:
    """A mock SnowflakeResource plus the connection it yields."""
    connection = MagicMock()
    resource = MagicMock()
    resource.get_connection.return_value.__enter__.return_value = connection
    resource.get_connection.return_value.__exit__.return_value = False
    return resource, connection


class TestMeltwaterSearchesFetch:
    """The credential is read by env var NAME, and nothing is filtered out."""

    @patch("sharkninja.meltwater.assets.searches._api")
    @patch("sharkninja.meltwater.assets.searches.dagster.EnvVar")
    def test_forwards_env_token_to_the_api(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """The token comes from the env var and goes straight to the client."""
        mock_envvar.return_value.get_value.return_value = "a-token"
        mock_api.fetch_searches.return_value = [{"id": 1, "name": "Creami"}]
        mock_api.to_search_records.return_value = [{_constants.ID_COLUMN: "1"}]

        result = meltwater_searches(context=_context())

        mock_api.fetch_searches.assert_called_once()
        assert mock_api.fetch_searches.call_args[0][0] == "a-token"
        assert result == [{_constants.ID_COLUMN: "1"}]

    @patch("sharkninja.meltwater.assets.searches._api")
    @patch("sharkninja.meltwater.assets.searches.dagster.EnvVar")
    def test_lands_every_search_unfiltered(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """The whole endpoint response is normalized, with no subsetting.

        The call costs one API call regardless of how many searches come back,
        so narrowing this dataset would buy nothing.
        """
        mock_envvar.return_value.get_value.return_value = "a-token"
        searches = [{"id": i, "name": f"S{i}"} for i in range(50)]
        mock_api.fetch_searches.return_value = searches
        mock_api.to_search_records.return_value = searches

        meltwater_searches(context=_context())

        mock_api.to_search_records.assert_called_once()
        assert mock_api.to_search_records.call_args[0][0] == searches

    @patch("sharkninja.meltwater.assets.searches._api")
    @patch("sharkninja.meltwater.assets.searches.dagster.EnvVar")
    def test_unset_env_var_raises_before_any_call(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """An unset token aborts before hitting the API."""
        mock_envvar.return_value.get_value.return_value = None

        with pytest.raises(RuntimeError, match=_constants.API_KEY_ENV_VAR):
            meltwater_searches(context=_context())

        mock_api.fetch_searches.assert_not_called()


class TestMeltwaterSearchesInS3:
    """Records are uploaded as one JSON object via put_object."""

    def _resource(self) -> tuple[MagicMock, MagicMock]:
        client = MagicMock()
        resource = MagicMock()
        resource.get_client.return_value = client
        return resource, client

    def test_uploads_under_the_searches_prefix(self) -> None:
        """The key sits under the module's saved-search S3 prefix."""
        resource, client = self._resource()
        records: list[dict[str, Any]] = [{_constants.ID_COLUMN: "1"}]

        relative_path = meltwater_searches_file_s3(
            context=_context(),
            records=records,
            new_s3_resource=resource,
        )

        _, kwargs = client.put_object.call_args
        assert kwargs["Bucket"] == common_constants.NEW_AWS_BUCKET
        assert kwargs["Key"].startswith(f"{_constants.S3_PREFIX_SEARCHES}/")
        assert kwargs["Key"].endswith(_constants.SEARCHES_FILE_NAME)
        assert json.loads(kwargs["Body"]) == records
        assert isinstance(relative_path, str)
        assert relative_path.endswith(_constants.SEARCHES_FILE_NAME)

    def test_returns_a_stage_relative_path(self) -> None:
        """The returned path excludes the prefix so the COPY targets one file."""
        resource, _ = self._resource()

        relative_path = meltwater_searches_file_s3(
            context=_context(),
            records=[],
            new_s3_resource=resource,
        )

        assert isinstance(relative_path, str)
        assert not relative_path.startswith(_constants.S3_PREFIX_SEARCHES)


class TestMeltwaterLoadSearchesToSnowflake:
    """Only this run's file is appended."""

    @patch("sharkninja.meltwater.assets.searches._snowflake.Client")
    def test_copies_only_this_runs_file(
        self, mock_client_cls: MagicMock
    ) -> None:
        """The COPY targets the run's relative path, not the whole prefix."""
        client = mock_client_cls.return_value
        resource, _ = _snowflake_resource()

        result = meltwater_searches_snowflake(
            context=_context(),
            staged_file="run-ts/searches.json",
            snowflake=resource,
        )

        assert [name for name, _, _ in client.mock_calls] == [
            "create_tables",
            "create_stage_from_env_vars",
            "copy_searches_into_table",
        ]
        client.copy_searches_into_table.assert_called_once_with(
            _constants.SEARCHES_STAGE, "run-ts/searches.json"
        )
        assert isinstance(result, dagster.MaterializeResult)
        assert result.metadata == {"staged_file": "run-ts/searches.json"}


class TestMeltwaterSearchesEdgeCases:
    """Empty and unusual payloads on the unfiltered searches chain."""

    @patch("sharkninja.meltwater.assets.searches._api")
    @patch("sharkninja.meltwater.assets.searches.dagster.EnvVar")
    def test_account_with_no_searches_is_not_an_error(
        self, mock_envvar: MagicMock, mock_api: MagicMock
    ) -> None:
        """An empty account yields an empty snapshot rather than raising.

        This chain mirrors the endpoint, so "the account has nothing" is a
        legitimate result. The analytics chain is where empty becomes a failure.
        """
        mock_envvar.return_value.get_value.return_value = "a-token"
        mock_api.fetch_searches.return_value = []
        mock_api.to_search_records.return_value = []
        assert meltwater_searches(context=_context()) == []

    def test_empty_record_list_uploads_a_valid_json_array(self) -> None:
        """An empty snapshot still writes parseable JSON, not an empty file.

        Snowflake reads these with STRIP_OUTER_ARRAY, so the body has to be a
        JSON array even when there is nothing in it.
        """
        client = MagicMock()
        resource = MagicMock()
        resource.get_client.return_value = client
        meltwater_searches_file_s3(
            context=_context(),
            records=[],
            new_s3_resource=resource,
        )
        assert json.loads(client.put_object.call_args[1]["Body"]) == []

    def test_each_run_writes_a_distinct_s3_key(self) -> None:
        """Two runs must not overwrite each other's snapshot.

        The append load carries no FORCE, so it relies on Snowflake load
        history keyed by file path; a reused path would silently skip the
        second load. Exercised on the helper because build_op_context reports a
        fixed "EPHEMERAL" run id and cannot express two distinct runs.
        """
        keys = []
        for run_id in ("run-a", "run-b"):
            client = MagicMock()
            resource = MagicMock()
            resource.get_client.return_value = client
            context = MagicMock()
            context.run_id = run_id
            _upload.upload_records(
                context=context,
                records=[],
                new_s3_resource=resource,
                s3_prefix=_constants.S3_PREFIX_SEARCHES,
                file_name=_constants.SEARCHES_FILE_NAME,
            )
            keys.append(client.put_object.call_args[1]["Key"])
        assert keys[0] != keys[1]
        assert "run-a" in keys[0] and "run-b" in keys[1]
