"""This module contains PLM integration tests."""

from collections.abc import Iterator
from typing import cast

import dotenv

import dagster
from sharkninja.plm import _constants, definitions


def test_plm_sensor() -> None:
    """Test the PLM sensor."""
    dotenv.load_dotenv()
    assert definitions.defs.resources
    context = dagster.build_sensor_context()
    partition_keys = _constants.PARTITIONS_DEF.get_partition_keys()
    index = 0
    for index, run_request in enumerate(
        cast(
            Iterator[dagster.RunRequest],
            definitions.plm(
                context,
                # pylint: disable=unsubscriptable-object
                plm_sftp_resource=definitions.defs.resources[
                    "plm_sftp_resource"
                ],
                # pylint: enable=unsubscriptable-object
            ),
        )
    ):
        partition_key = partition_keys[index]
        assert run_request.run_key == f"{partition_key}-2025-07-04.csv"
        assert run_request.partition_key == partition_key
        for asset_name in [
            "plm_local",
            "plm_snowflake_table",
        ]:
            assert (
                run_request.run_config["ops"][asset_name]["config"][
                    "file_path"
                ]
                == f"/plm_team/{partition_key}/{partition_key}-2025-07-04.csv"
            )
    assert (
        index == len(partition_keys) - 1
    ), "The number of run requests should match the number of partition keys."
