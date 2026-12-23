"""Unit tests for the HAP Snowflake client, run against the real SQL."""

from unittest import mock

import pandas as pd
import pytest
import snowflake.connector

from sharkninja.hap_allocation import _constants, _snowflake

_KEY = "hap/HAP_Allocation_Forecast_20261016_100000.csv"


def _recording_client() -> tuple[_snowflake.Client, mock.MagicMock]:
    """A real client over a connection double that records each script."""
    conn = mock.MagicMock()
    conn.execute_stream.return_value = []
    return _snowflake.Client(mock.MagicMock(), conn), conn


def _rendered(conn: mock.MagicMock) -> list[str]:
    """Every script the client asked the connection to run."""
    return [c.args[0].getvalue() for c in conn.execute_stream.call_args_list]


class TestClient:
    """Tests for the Snowflake client, run against the real SQL scripts."""

    def test_every_script_renders_with_its_mapping(self) -> None:
        """Each client method fills every placeholder in its script."""
        hap_client, conn = _recording_client()

        hap_client.create_tables()
        hap_client.get_loaded_etags()
        hap_client.load_file(_KEY, '"e1"')
        hap_client.record_file(_KEY, '"e1"')

        rendered = _rendered(conn)
        assert len(rendered) == 6
        assert not any("{" in sql or "}" in sql for sql in rendered)

    def test_load_file_records_the_file_before_commit(self) -> None:
        """The append and the history record commit together."""
        hap_client, conn = _recording_client()
        calls = mock.Mock()
        calls.attach_mock(conn.execute_stream, "run")
        calls.attach_mock(conn.commit, "commit")

        hap_client.load_file(_KEY, '"e1"')

        assert [c[0] for c in calls.mock_calls] == ["run", "run", "commit"]
        assert 'merge into "_LOAD_HISTORY"' in _rendered(conn)[1]

    @pytest.mark.parametrize(
        "rollback_error",
        [None, snowflake.connector.errors.OperationalError("gone")],
        ids=["rolled-back", "rollback-failed"],
    )
    def test_load_file_failure_keeps_the_original_error(
        self, rollback_error: Exception | None
    ) -> None:
        """A failed append rolls back and re-raises its own error, even when
        the rollback also fails.
        """
        hap_client, conn = _recording_client()
        conn.execute_stream.side_effect = RuntimeError("boom")
        conn.rollback.side_effect = rollback_error

        with pytest.raises(RuntimeError, match="boom"):
            hap_client.load_file(_KEY, '"e1"')
        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()

    @pytest.mark.parametrize("method", ["load_file", "record_file"])
    def test_key_and_etag_cannot_leave_their_literals(
        self, method: str
    ) -> None:
        """The client escapes quotes in the key and ETag."""
        hap_client, conn = _recording_client()

        getattr(hap_client, method)("hap/it's.csv", "e'1")

        sql = _rendered(conn)[-1]
        assert "'hap/it''s.csv'" in sql
        assert "'e''1'" in sql

    def test_stage_writes_the_table_load_file_reads(self) -> None:
        """The shared temp-table writer names the table STAGING_TABLE."""
        hap_client, conn = _recording_client()
        with mock.patch(
            "snowflake.connector.pandas_tools.write_pandas",
            return_value=(True, 1, 1, None),
        ) as write_pandas:
            hap_client.stage(pd.DataFrame({"A": [1]}), "TEST_DB")

        assert write_pandas.call_args.kwargs["conn"] is conn
        assert (
            write_pandas.call_args.kwargs["table_name"]
            == _constants.STAGING_TABLE
        )
