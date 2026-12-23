"""This module contains EMEA POS integration tests."""

from typing import cast

import dotenv

import dagster
from sharkninja.emea_pos import _constants, definitions


def test_emea_pos_sensor() -> None:
    """Tests the EMEA POS sensor against the live SFTP server.

    Asserts the shape of what the sensor reports rather than how much of it.
    Production moves each file into the archive once it reaches S3, so the
    drop directory holds only what is outstanding and any count is a moving
    target - an empty one is a healthy steady state, not a failure.
    """
    dotenv.load_dotenv()
    assert definitions.defs.resources
    # pylint: disable=unsubscriptable-object
    sftp_resource = definitions.defs.resources["emea_pos_sftp_resource"]
    # pylint: enable=unsubscriptable-object
    context = dagster.build_sensor_context()
    sensor_result = cast(
        dagster.SensorResult,
        definitions.emea_pos_sensor(
            context,
            emea_pos_sftp_resource=sftp_resource,
        ),
    )

    assert not sensor_result.skip_reason
    assert sensor_result.dynamic_partitions_requests
    partition_keys = sensor_result.dynamic_partitions_requests[
        0
    ].partition_keys
    run_requests = sensor_result.run_requests or []
    assert len(run_requests) == len(partition_keys)
    assert len(set(partition_keys)) == len(partition_keys)

    for key, request in zip(partition_keys, run_requests):
        assert key.startswith("4")
        assert key.endswith(_constants.EDI_SUFFIX)
        # Currys files whose Saturday an archived delivery has claimed. They
        # stay in the drop directory and must never be requested.
        assert key not in (
            "41109_PPRHDR_0008117434.edi",
            "41109_PPRHDR_0008209216.edi",
        )
        assert request.run_key == request.partition_key == key

    # The point of archiving: a file that has been moved is never requested
    # again, so nothing the sensor reports may also be in the archive.
    archived_names = {
        attr.filename
        for attr in sftp_resource.get_client().listdir_attr(
            str(_constants.ARCHIVE_SFTP_DIRECTORY)
        )
    }
    assert not archived_names.intersection(partition_keys)
