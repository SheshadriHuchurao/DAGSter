"""In this module are tests of the module `definitions`."""

from collections.abc import Iterator
from typing import cast
from unittest import mock

import pytest

import dagster
from sharkninja.new_horizons import _constants, definitions

# Parameter names must match fixture names in order for fixtures to be
# used.
# pylint: disable=redefined-outer-name


@pytest.fixture
def partition_keys() -> list[str]:
    """Partition keys for the New Horizons assets."""
    return list(_constants.PARTITIONS_DEF.get_partition_keys())


def test_new_horizon(partition_keys: list[str]) -> None:
    """Tests the sensor `new_horizon`."""
    context = dagster.build_sensor_context()
    sftp_res = mock.Mock()
    sftp_res.get_client.return_value.stat.return_value.st_mtime = 2
    count = 0
    for run_request in cast(
        Iterator[dagster.RunRequest],
        # If the keyword `sftp_resource` is omitted, an error is raised.
        # pylint: disable=redundant-keyword-arg
        definitions.new_horizon(context, sftp_resource=sftp_res),
        # pylint: enable=redundant-keyword-arg
    ):
        assert isinstance(run_request.run_key, str)
        run_key_pieces = run_request.run_key.split(":")
        assert len(run_key_pieces) == 2
        assert run_key_pieces[1] == "2"
        file_name = run_key_pieces[0]
        assert file_name in partition_keys
        assert file_name == run_request.partition_key
        count += 1
    assert count == len(partition_keys)
