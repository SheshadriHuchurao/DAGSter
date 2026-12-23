"""Unit tests for sharkninja.trackit._snowflake."""

from unittest.mock import MagicMock, patch

from sharkninja.trackit import _constants, _snowflake


class TestClient:
    """Tests for the TrackIT Snowflake Client."""

    def _make_client(self) -> _snowflake.Client:
        """Creates a Client with mocked dependencies."""
        return _snowflake.Client(MagicMock(), MagicMock())

    @patch.object(_snowflake.Client, "execute_domain_script")
    def test_create_tables(self, mock_exec: MagicMock) -> None:
        """Creates the main and staging tables with the right mapping."""
        self._make_client().create_tables()
        mock_exec.assert_called_once_with(
            "create_table",
            {
                "schema_name": _constants.SCHEMA_NAME,
                "table_name": _constants.SHIPMENTS_TABLE,
                "staging_table": _constants.SHIPMENTS_STAGING_TABLE,
            },
        )

    @patch.object(_snowflake.Client, "execute_domain_script")
    def test_load_staging(self, mock_exec: MagicMock) -> None:
        """Loads a specific staged file into the staging table."""
        self._make_client().load_staging("dt=2026-07-15/x.json.gz")
        mock_exec.assert_called_once_with(
            "load_staging",
            {
                "staging_table": _constants.SHIPMENTS_STAGING_TABLE,
                "stage_name": _constants.SHIPMENTS_STAGE,
                "file_path": "dt=2026-07-15/x.json.gz",
            },
        )

    @patch.object(_snowflake.Client, "execute_domain_script")
    def test_swap_into_table(self, mock_exec: MagicMock) -> None:
        """Swaps staging into the live table via the swap script."""
        self._make_client().swap_into_table()
        mock_exec.assert_called_once_with(
            "swap_into_table",
            {
                "table_name": _constants.SHIPMENTS_TABLE,
                "staging_table": _constants.SHIPMENTS_STAGING_TABLE,
            },
        )

    @patch.object(_snowflake.Client, "execute_domain_script")
    def test_count_rows(self, mock_exec: MagicMock) -> None:
        """Returns the integer count for the live table."""
        mock_exec.return_value = [(42,)]
        assert self._make_client().count_rows() == 42
        mock_exec.assert_called_once_with(
            "count_rows", {"table_name": _constants.SHIPMENTS_TABLE}
        )

    @patch.object(_snowflake.Client, "execute_domain_script")
    def test_count_staging_rows(self, mock_exec: MagicMock) -> None:
        """Returns the integer count for the staging table."""
        mock_exec.return_value = [(7,)]
        assert self._make_client().count_staging_rows() == 7
        mock_exec.assert_called_once_with(
            "count_rows", {"table_name": _constants.SHIPMENTS_STAGING_TABLE}
        )
