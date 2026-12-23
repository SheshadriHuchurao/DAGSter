"""In this module are tests of the module `definitions`."""

from datetime import datetime
from typing import cast
from unittest import mock

import dagster
from sharkninja.sftp_us_east_1 import definitions


@mock.patch(
    "sharkninja.sftp_us_east_1.definitions.get_objects",
    return_value=[{"Key": "s3://mguser/file1.xlsx"}],
)
def test_manning_gottlieb_sensor_new_keys(_) -> None:
    """Tests the sensor `manning_gottlieb_sensor`."""
    context = dagster.build_sensor_context()
    s3_res = mock.Mock()
    count = 0
    sensor_result = cast(
        dagster.SensorResult,
        definitions.manning_gottlieb_sensor(context, new_s3_resource=s3_res),
    )
    assert sensor_result.run_requests
    for run_request in sensor_result.run_requests:
        today = datetime.today().strftime("%Y-%m-%d")
        assert isinstance(run_request.run_key, str)
        assert run_request.run_key.startswith(f"s3_file_processing_{today}")
        count += 1

    assert count == 1


@mock.patch(
    "sharkninja.sftp_us_east_1.definitions.get_objects", return_value=[]
)
def test_manning_gottlieb_sensor_no_new_keys(_) -> None:
    """Tests the sensor `manning_gottlieb_sensor`."""
    context = dagster.build_sensor_context()
    s3_res = mock.Mock()

    sensor_result = definitions.manning_gottlieb_sensor(
        context, new_s3_resource=s3_res
    )

    assert isinstance(sensor_result, dagster.SkipReason)
