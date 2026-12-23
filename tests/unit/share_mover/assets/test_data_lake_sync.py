"""In this module are unit tests for the module `data_lake_sync`."""

from unittest import mock

import pytest

from dagster import build_asset_context
from sharkninja.share_mover import _constants
from sharkninja.share_mover.assets import _helpers, data_lake_sync

# It is fine for tests to access protected members.
# pylint: disable=protected-access
# pylint: disable=line-too-long
# pylint: disable=duplicate-code


def test_yipit_data() -> None:
    """Tests method 'yipit_data'"""
    with mock.patch(
        "dagster_snowflake.SnowflakeResource"
    ) as mock_snowflake_resource:
        mock_conn = mock.MagicMock()
        mock_cursor = mock.MagicMock()
        mock_cursor.fetchone.return_value = ("TEST_DATABASE", "TEST_SCHEMA")
        mock_conn.cursor.return_value = mock_cursor

        # mock_snowflake_resource = mock.MagicMock(spec=SnowflakeResource)
        mock_snowflake_resource.get_connection.return_value.__enter__.return_value = (
            mock_conn
        )
        mock_snowflake_resource.schema_ = "TEST_SCHEMA"

        asset_exec_context = build_asset_context()

        data_lake_sync.yipit_data(
            context=asset_exec_context, snowflake_us=mock_snowflake_resource
        )

        mock_cursor.execute.assert_any_call(
            _helpers.gen_query(
                _constants.YIPIT_SOURCE_TABLE,
                _constants.YIPIT_TARGET_TABLE,
            )
        )
        mock_cursor.execute.assert_any_call(
            "select current_database(), current_schema()"
        )


def test_yipit_data_raises_when_no_current_database_row() -> None:
    """Tests that 'yipit_data' raises when the database/schema lookup returns no row"""
    with mock.patch(
        "dagster_snowflake.SnowflakeResource"
    ) as mock_snowflake_resource:
        mock_conn = mock.MagicMock()
        mock_cursor = mock.MagicMock()
        mock_cursor.fetchone.return_value = None
        mock_conn.cursor.return_value = mock_cursor

        mock_snowflake_resource.get_connection.return_value.__enter__.return_value = (
            mock_conn
        )
        mock_snowflake_resource.schema_ = "TEST_SCHEMA"

        asset_exec_context = build_asset_context()

        with pytest.raises(
            RuntimeError,
            match="Failed to fetch current database and schema from Snowflake",
        ):
            data_lake_sync.yipit_data(
                context=asset_exec_context,
                snowflake_us=mock_snowflake_resource,
            )


def test_trackstreet_data() -> None:
    """Tests method 'trackstreet_data'"""
    with mock.patch(
        "dagster_snowflake.SnowflakeResource"
    ) as mock_snowflake_resource:
        mock_conn = mock.MagicMock()
        mock_cursor = mock.MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_snowflake_resource.get_connection.return_value.__enter__.return_value = (
            mock_conn
        )
        mock_snowflake_resource.schema_ = "TEST_SCHEMA"

        asset_exec_context = build_asset_context(
            resources={"snowflake_us": mock_snowflake_resource}
        )

        # pylint: disable=no-value-for-parameter
        data_lake_sync.trackstreet_data(context=asset_exec_context)
        mock_cursor.execute.assert_any_call(
            _helpers.gen_query(
                "TRACKSTREET_SN.POC.SHARKNINJA_PRICING",
                "trackstreet.SHARKNINJA_PRICING",
            )
        )
        mock_cursor.execute.assert_any_call(
            "create schema if not exists trackstreet"
        )


def test_salesforce_qa_sync() -> None:
    """Tests method 'salesforce_qa_sync'"""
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
        data_lake_sync.salesforce_qa_sync(context=asset_exec_context)

        mock_cursor.execute.assert_called_with(
            _helpers.gen_query_with_col_aliases(
                'RBB92105_PROD1CDP1ACCOUNT1_SNOWFLAKE_QA_00DDV000003LOVWMAY."schema_Snowflake_QA"."WebStore_Home__dll"',
                "salesforce_qa.WebStore_Home__dll",
                "",
            )
        )


def test_salesforce_prod_sync() -> None:
    """Tests method 'salesforce_prod_sync'"""
    with mock.patch(
        "dagster_snowflake.SnowflakeResource"
    ) as mock_snowflake_resource:
        mock_conn = mock.MagicMock()
        mock_cursor = mock.MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_snowflake_resource.get_connection.return_value.__enter__.return_value = (
            mock_conn
        )
        mock_snowflake_resource.schema_ = "TEST_SCHEMA"

        asset_exec_context = build_asset_context(
            resources={"snowflake_us": mock_snowflake_resource}
        )

        # pylint: disable=no-value-for-parameter
        data_lake_sync.salesforce_prod_sync(context=asset_exec_context)

        mock_cursor.execute.assert_called_with(
            _helpers.gen_query_with_col_aliases(
                'RBB92105_PROD1CDP1ACCOUNT1_SNOWFLAKE_PROD_00DHS000008NIDIMAE."schema_Snowflake_PROD"."WebStore_Home__dll"',
                "salesforce_prod.WebStore_Home__dll",
                "",
            )
        )
