"""Unit tests for sharkninja.admitad_api._snowflake."""

from unittest.mock import MagicMock, patch

from sharkninja.admitad_api import _snowflake


class TestClient:
    """Tests for the Admitad Snowflake Client."""

    def _make_client(self) -> _snowflake.Client:
        """Creates a Client with mocked dependencies."""
        logger = MagicMock()
        connection = MagicMock()
        return _snowflake.Client(logger, connection)

    @patch.object(_snowflake.Client, "execute_domain_script")
    def test_create_table(self, mock_exec: MagicMock) -> None:
        """Calls execute_domain_script with create_table mapping."""
        client = self._make_client()
        client.create_table("ADMITAD.ACTIONS_REPORT", "action_data")
        mock_exec.assert_called_once_with(
            "create_table",
            {
                "schema_name": "ADMITAD",
                "table_name": "ADMITAD.ACTIONS_REPORT",
                "column_name": "action_data",
            },
        )

    @patch("sharkninja.common.snowflake.dagster")
    @patch.object(_snowflake.Client, "execute_domain_script")
    def test_copy_into_table(
        self, mock_exec: MagicMock, mock_dagster: MagicMock
    ) -> None:
        """Calls execute_domain_script with copy_into_table mapping."""
        mock_dagster.EnvVar.return_value.get_value.side_effect = [
            "key123",
            "secret456",
        ]
        client = self._make_client()
        client.copy_into_table(
            "ADMITAD.ACTIONS_REPORT",
            "ADMITAD.MY_STAGE",
            "action_data",
        )
        mock_exec.assert_called_once_with(
            "copy_into_table",
            {
                "table_name": "ADMITAD.ACTIONS_REPORT",
                "stage_name": "ADMITAD.MY_STAGE",
                "column_name": "action_data",
                "key_id": "key123",
                "secret_key": "secret456",
            },
        )
