"""End-to-end EMEA POS tests."""

import os
import shutil

import pytest

import dagster
from sharkninja import definitions
from sharkninja.common import timestamp_utils
from sharkninja.emea_pos import _assets as emea_pos_assets
from sharkninja.emea_pos import _common as emea_pos_common

# pylint: disable=protected-access
# It is fine for tests to access protected members of directly tested code.


@pytest.mark.parametrize(
    "file_name,key,content_length",
    [
        (
            "41109_PPRHDR_0008090073.edi",
            "raw/currys_uk/edi/41109_PPRHDR_0008090073.edi",
            1639498,
        ),
        (
            "45221_SLSRPT_$[SOURCE_FILENAME]_0009786658.edi",
            "raw/euronicsdaily_de/edi/45221_SLSRPT_0009786658.edi",
            45420,
        ),
    ],
)
def test_job(file_name: str, key: str, content_length: int) -> None:
    """Tests the EMEA POS job."""
    shutil.rmtree(emea_pos_assets._DOWNLOAD_DIR, ignore_errors=True)
    start = timestamp_utils.get_current_time_utc()
    job = definitions.defs.get_job_def("emea_pos_sftp_to_s3")
    assert emea_pos_common.partitions_def.name
    with dagster.instance_for_test() as dagster_instance:
        dagster_instance.add_dynamic_partitions(
            partitions_def_name=emea_pos_common.partitions_def.name,
            partition_keys=[file_name],
        )
        result = job.execute_in_process(
            instance=dagster_instance,
            partition_key=file_name,
            resources=definitions.defs.resources,
        )
    assert result.success
    assert isinstance(definitions.defs.resources, dict)
    # pylint: disable=unsubscriptable-object
    uninitialized_s3_resource = definitions.defs.resources["new_s3_resource"]
    # pylint: enable=unsubscriptable-object
    initialized_s3_resource = (
        uninitialized_s3_resource.process_config_and_initialize()
    )
    s3_client = initialized_s3_resource.get_client()
    bucket = os.environ["EMEA_POS_S3_BUCKET"]
    object_metadata = s3_client.head_object(
        Bucket=bucket,
        Key=key,
    )
    assert object_metadata["ContentLength"] == content_length
    assert object_metadata["LastModified"] > start
