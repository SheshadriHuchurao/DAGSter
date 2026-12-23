"""In this module are tests for the module `user_profile`."""

import io
from unittest import mock

import dagster
from sharkninja.common import constants
from sharkninja.zoom.assets import user_profile
from tests.unit import _utils


def test_user_profiles_s3() -> None:
    """Tests the asset `user_profiles_s3`."""
    s3_resource = mock.MagicMock()
    user_profiles_csv = io.BytesIO()
    user_profile.user_profiles_s3(s3_resource, user_profiles_csv)
    s3_resource.get_client.assert_called_once_with()
    s3_client = s3_resource.get_client.return_value
    args = s3_client.upload_fileobj.call_args.args
    assert args[0] == user_profiles_csv
    assert args[1] == constants.BUCKET
    assert args[2].endswith("/zoom/user-profiles.csv.gz")


def test_user_profiles_table() -> None:
    """Tests the asset `user_profiles_table`."""
    context = dagster.build_asset_context()
    context.log.metadata["job_name"] = "a_job"
    context.log.metadata["op_name"] = "an_op"
    s3_resource = mock.MagicMock()
    snowflake_resource = mock.MagicMock()
    user_profile.user_profiles_table(context, s3_resource, snowflake_resource)
    extractor = _utils.SQLStatementExtractor.from_mock_db_resource(
        snowflake_resource
    )
    assert extractor.get(0) == (
        "CREATE SCHEMA IF NOT EXISTS zoom;\nUSE SCHEMA zoom;\n"
    )
    assert extractor.get(1).startswith("CREATE STAGE IF NOT EXISTS the_stage")
    assert extractor.get(2) == (
        "CREATE TAG IF NOT EXISTS git_hub_repo;\n"
        "CREATE TAG IF NOT EXISTS dagster_job;\n"
        "CREATE TAG IF NOT EXISTS dagster_op;\n"
    )
    assert extractor.get(3).startswith(
        "CREATE TABLE IF NOT EXISTS user_profiles"
    )
    assert (
        "ALTER TABLE user_profiles SET TAG\n"
        "git_hub_repo = 'sharkninjadata/dagster'"
    ) in extractor.get(4)
    assert extractor.get(5).startswith(
        "COPY INTO user_profiles\nFROM @the_stage"
    )
