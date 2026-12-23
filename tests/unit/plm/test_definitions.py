"""This module contains tests for the module `definitions`."""

from collections.abc import Iterator
from typing import cast

import pytest

import dagster
from sharkninja.plm import _constants, definitions
from tests.unit import _utils

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_plm_sensor_yields_run_request() -> None:
    """Tests that the sensor yields a run request for a valid file name."""
    context = dagster.build_sensor_context()
    file_name = (
        f"{_constants.PARTITIONS_DEF.get_partition_keys()[0]}-2024-06-21.csv"
    )
    resource = _utils.build_mock_sftp_resource(["older.csv", file_name])
    run_request_count = 0
    for run_request in cast(
        Iterator[dagster.RunRequest],
        definitions.plm(context, plm_sftp_resource=resource),
    ):
        assert run_request.run_key == file_name
        assert (
            run_request.partition_key
            == _constants.PARTITIONS_DEF.get_partition_keys()[0]
        )
        expected_path = f"/plm_team/{run_request.partition_key}/{file_name}"
        assert (
            run_request.run_config["ops"]["plm_local"]["config"]["file_path"]
            == expected_path
        )
        run_request_count += 1
    assert run_request_count == 1


def test_plm_sensor_skips_invalid_file(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Tests that the sensor skips files with unexpected names."""
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(["a.csv", "invalid.txt"])
    run_request_count = 0
    for _ in cast(
        Iterator[dagster.RunRequest],
        definitions.plm(context, plm_sftp_resource=resource),
    ):
        run_request_count += 1
    assert run_request_count == 0
    log_output = capsys.readouterr().err
    assert (
        'The file name "invalid.txt" does not match the expected pattern'
        in log_output
    )
