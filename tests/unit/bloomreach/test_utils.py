"""Unit tests for Bloomreach utility functions."""

from unittest.mock import MagicMock, patch

from sharkninja.bloomreach.assets import utils


def test_create_snowflake_table():
    """Check create_snowflake_table executes SQL."""
    context = MagicMock()
    conn = MagicMock()
    with patch(
        "sharkninja.bloomreach.assets.utils._snowflake.Client"
    ) as client_cls:
        client = client_cls.return_value
        utils.create_snowflake_table(context, conn, "test_table")
        client_cls.assert_called_once_with(context.log, conn)
        client.create_and_set_schema.assert_called_once_with()
        client.create_table.assert_called_once_with("test_table")


def test_create_snowflake_stage():
    """Confirm create_snowflake_stage executes stage SQL."""
    context = MagicMock()
    conn = MagicMock()
    with patch(
        "sharkninja.bloomreach.assets.utils._snowflake.Client"
    ) as client_cls:
        client = client_cls.return_value
        result = utils.create_snowflake_stage(
            context,
            conn,
            MagicMock(),
            "stage",
            utils.StageConfig(
                bucket="bucket",
                path="path",
            ),
        )
        client_cls.assert_called_once_with(context.log, conn)
        client.create_stage_custom.assert_called_once()
        assert result == "stage"


def test_copy_into_table():
    """Ensure copy_into_table runs COPY statement."""
    context = MagicMock()
    conn = MagicMock()
    with patch(
        "sharkninja.bloomreach.assets.utils._snowflake.Client"
    ) as client_cls:
        client = client_cls.return_value
        utils.copy_into_table(context, conn, "table", "stage")
        client_cls.assert_called_once_with(context.log, conn)
        client.copy_into_table.assert_called_once_with("table", "stage")
