"""In this module are tests for the module `definitions`."""

from typing import Final
from unittest import mock

import dagster
from sharkninja import definitions as sharkninja_definitions
from sharkninja.retailer_pos_returns import (
    definitions,
)
from tests.unit import _utils

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def _mock_snowflake_resource(
    retailer_has_data: bool = True,
    existing_table_names: list[str] | None = None,
    audited_files: dict[str, list[tuple[str, float]]] | None = None,
) -> mock.Mock:
    """A Snowflake resource whose `_existing_table_names`/the
    per-table row-peek answer `retailer_has_data` (default
    `["HOME_DEPOT"]`), and `_audit.read_all_audited_files` answers
    `audited_files` (empty by default, so `_bootstrap_retailer` falls
    through to SFTP)."""
    cursor = mock.MagicMock()

    def _fetchall_side_effect() -> list[tuple[object, ...]]:
        sql = cursor.execute.call_args.args[0]
        if "RETAILER_FILE_LOAD_AUDIT" in sql:
            return [
                (retailer_key, file_name, mtime)
                for retailer_key, files in (audited_files or {}).items()
                for file_name, mtime in files
            ]
        # The remaining fetchall caller is _existing_table_names's own
        # batched SHOW TABLES query -- description mimics its real
        # shape (`name` is what the function reads).
        cursor.description = [("name",)]
        if not retailer_has_data:
            return []
        return [(name,) for name in existing_table_names or ["HOME_DEPOT"]]

    def _fetchone_side_effect() -> tuple[object, ...] | None:
        # The only fetchone caller left is _retailer_has_data's own
        # per-table row-peek.
        return (1,) if retailer_has_data else (0,)

    cursor.fetchall.side_effect = _fetchall_side_effect
    cursor.fetchone.side_effect = _fetchone_side_effect
    connection = mock.MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    resource = mock.MagicMock()
    resource.get_connection.return_value.__enter__.return_value = connection
    return resource


def _sensor_context(
    resource: mock.Mock,
    cursor: str | None = None,
    snowflake_resource: mock.Mock | None = None,
) -> dagster.SensorEvaluationContext:
    """A sensor context with the SFTP (and Snowflake) resource already
    bound -- passing it as a call kwarg instead would make Dagster
    build a *separate* merged context internally, so `context.
    update_cursor` wouldn't mutate this object and `.cursor` would
    never reflect it."""
    return dagster.build_sensor_context(
        instance=dagster.DagsterInstance.ephemeral(),
        cursor=cursor,
        resources={
            "retailer_pos_returns_sftp": resource,
            "snowflake": snowflake_resource or _mock_snowflake_resource(),
        },
    )


def test_retailer_pos_returns_costco_us_sensor() -> None:
    """Tests `retailer_pos_returns_costco_us_sensor`."""
    file_names: Final = (
        "26-8 Consolidated.xlsx",
        "26-9 Costco US Consolidated.xlsx",
    )
    mock_sftp = _utils.build_mock_sftp_resource(list(file_names))
    context = _sensor_context(mock_sftp)
    sensor = sharkninja_definitions.defs.get_sensor_def(
        "retailer_pos_returns_costco_us_sensor"
    )
    result = sensor(context)
    assert isinstance(result, dagster.SensorResult)
    assert result.run_requests
    assert len(result.run_requests) == 2
    for idx, name in enumerate(file_names):
        run_request = result.run_requests[idx]
        assert isinstance(run_request, dagster.RunRequest)
        assert run_request.run_key == name
        assert run_request.partition_key == name
    assert result.dynamic_partitions_requests
    assert len(result.dynamic_partitions_requests) == 1
    assert result.dynamic_partitions_requests[0].partition_keys == list(
        file_names
    )


def test_detect_files_returns_all_files_when_no_substring() -> None:
    """The sensor requests one run for every file."""
    file_names: Final = ("file1.xlsx", "file2.csv", "file3.txt")
    mock_sftp = _utils.build_mock_sftp_resource(list(file_names))
    context = dagster.build_sensor_context(
        resources={"retailer_pos_returns_sftp": mock_sftp}
    )

    config = mock.Mock()
    config.sftp_dir = "/test/dir"
    config.partitions_def = dagster.DynamicPartitionsDefinition(
        name="test_partitions"
    )

    result = definitions._detect_files(context, mock_sftp, config)

    assert isinstance(result, dagster.SensorResult)
    assert isinstance(result.run_requests, list)
    assert len(result.run_requests) == 3
    run_keys = [req.run_key for req in result.run_requests]
    assert set(run_keys) == set(file_names)
    for req in result.run_requests:
        assert req.partition_key == req.run_key


def test_detect_files_filters_files_by_substring() -> None:
    """The sensor requests runs only for retained file names."""
    file_names: Final = (
        "month 1.xlsx",
        "month 2.xlsx",
        "YTD 1.xlsx",
        "YTD 2.xlsx",
    )
    mock_sftp = _utils.build_mock_sftp_resource(list(file_names))
    context = dagster.build_sensor_context(
        resources={"retailer_pos_returns_sftp": mock_sftp}
    )

    config = mock.Mock()
    config.sftp_dir = "/test/dir"
    config.partitions_def = dagster.DynamicPartitionsDefinition(
        name="test_partitions"
    )

    result = definitions._detect_files(
        context, mock_sftp, config, required_substring="YTD"
    )

    assert isinstance(result, dagster.SensorResult)
    assert isinstance(result.run_requests, list)
    assert len(result.run_requests) == 2
    run_keys = [req.run_key for req in result.run_requests]
    assert set(run_keys) == {"YTD 1.xlsx", "YTD 2.xlsx"}
    for req in result.run_requests:
        assert isinstance(req.run_key, str)
        assert "YTD" in req.run_key
