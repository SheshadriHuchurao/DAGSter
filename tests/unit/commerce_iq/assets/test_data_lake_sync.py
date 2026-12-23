"""In this module are unit tests for the module `data_lake_sync`."""

from unittest import mock

from dagster import build_asset_context
from sharkninja.commerce_iq.assets import data_lake_sync

# It is fine for tests to access protected members.
# pylint: disable=protected-access
# pylint: disable=line-too-long
# pylint: disable=duplicate-code


def test_boomerang_commerce() -> None:
    """Tests method 'boomerang_commerce'"""
    with mock.patch(
        "dagster_snowflake.SnowflakeResource"
    ) as mock_snowflake_resource:
        mock_conn = mock.MagicMock()
        mock_cursor = mock.MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        # mock_snowflake_resource = mock.MagicMock(spec=SnowflakeResource)
        mock_snowflake_resource.get_connection.return_value.__enter__.return_value = (
            mock_conn
        )
        mock_snowflake_resource.schema_ = "TEST_SCHEMA"

        asset_exec_context = build_asset_context(
            resources={"snowflake_us": mock_snowflake_resource}
        )

        # pylint: disable=no-value-for-parameter
        data_lake_sync.boomerang_commerce(context=asset_exec_context)

        mock_cursor.execute.assert_any_call(
            data_lake_sync.gen_query(
                "BOOMERANG_COMMERCE.MARKETSHARE_CUBES.MS_ESTIMATIONS_METADATA",
                "commerce_iq.MS_ESTIMATIONS_METADATA",
            )
        )


def test_boomerang_commerce_ca() -> None:
    """Tests method 'boomerang_commerce'"""
    with mock.patch(
        "dagster_snowflake.SnowflakeResource"
    ) as mock_snowflake_resource:
        mock_conn = mock.MagicMock()
        mock_cursor = mock.MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        # mock_snowflake_resource = mock.MagicMock(spec=SnowflakeResource)
        mock_snowflake_resource.get_connection.return_value.__enter__.return_value = (
            mock_conn
        )
        mock_snowflake_resource.schema_ = "TEST_SCHEMA"

        asset_exec_context = build_asset_context(
            resources={"snowflake_us": mock_snowflake_resource}
        )

        # pylint: disable=no-value-for-parameter
        data_lake_sync.boomerang_commerce_ca(context=asset_exec_context)

        mock_cursor.execute.assert_any_call(
            data_lake_sync.gen_query(
                "BOOMERANG_COMMERCE_CA.MARKETSHARE_CUBES.MS_ESTIMATIONS_METADATA",
                "commerce_iq.MS_ESTIMATIONS_METADATA_CA",
            )
        )
