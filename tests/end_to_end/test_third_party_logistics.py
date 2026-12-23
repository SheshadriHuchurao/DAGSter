"""In this module are end-to-end tests for `third_party_logistics`."""

import shutil
from typing import Final
from unittest import mock

import pytest
import snowflake.connector

import dagster
from sharkninja import definitions
from sharkninja.third_party_logistics import _common as common_3pl
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import (
    barrett_cyclecount,
    barrett_inventory,
    motivational_inventory,
    unis_inventory,
)
from tests.end_to_end import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@pytest.fixture(autouse=True, scope="module")
def use_3pl_schema(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Sets the Snowflake schema for the tests."""
    _common.set_schema(snowflake_cursor, _constants.THIRD_PARTY_LOGISTICS)


def test_barrett_inventory(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the Barrett inventory pipeline."""
    shutil.rmtree(barrett_inventory._DOWNLOAD_DIR, ignore_errors=True)
    table_handler = _common.TableHandler(
        snowflake_cursor, barrett_inventory.DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def(
        str(barrett_inventory.DATA_SET_DEF.data_set_name)
    )
    assert common_3pl.barrett_partitions_def.name
    timestamp: Final = "20250926000758328"
    with dagster.instance_for_test() as dagster_instance:
        dagster_instance.add_dynamic_partitions(
            partitions_def_name=common_3pl.barrett_partitions_def.name,
            partition_keys=[timestamp],
        )
        result = job.execute_in_process(
            instance=dagster_instance,
            partition_key=timestamp,
            resources=definitions.defs.resources,
        )
    assert result.success
    table_handler.assert_table_has_expected_count(89, ("_file_name", "item"))


def test_barrett_cyclecount() -> None:
    """Tests the Barrett cycle count pipeline.

    Only success is asserted, as for the other unpartitioned feeds: this
    job replaces its table with every conforming workbook in
    `/barrett/CycleCount` on each run, and the 3PL adds a workbook there
    weekly, so any exact row count would go stale on its own.
    """
    shutil.rmtree(barrett_cyclecount._DOWNLOAD_DIR, ignore_errors=True)
    job = definitions.defs.get_job_def(
        f"{_constants.THIRD_PARTY_LOGISTICS}_"
        f"{barrett_cyclecount.DATA_SET_DEF.data_set_name}"
    )

    result = job.execute_in_process(resources=definitions.defs.resources)

    assert result.success
    # The columns the real workbooks carry are the columns the landing table
    # declares. This check is WARN severity, so it cannot fail the run on
    # its own - asserting it here is what makes real column drift visible.
    evaluations = result.get_asset_check_evaluations()
    assert [evaluation.check_name for evaluation in evaluations] == [
        "barrett_cyclecount_columns_are_declared"
    ]
    assert all(evaluation.passed for evaluation in evaluations)


def test_motivational_inventory(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the Motivational inventory pipeline."""
    shutil.rmtree(motivational_inventory._DOWNLOAD_DIR, ignore_errors=True)
    table_handler = _common.TableHandler(
        snowflake_cursor, motivational_inventory.DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def(
        str(motivational_inventory.DATA_SET_DEF.data_set_name)
    )
    result = job.execute_in_process(
        partition_key=dagster.MultiPartitionKey(
            {
                motivational_inventory.DATE: "2025-08-10",
                motivational_inventory.MERCHANT_ID: "142",
            }
        ),
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        47_038, ("_file_name", "pallet_tag")
    )


def test_unis_cycle_count() -> None:
    """Tests the UNIS cycle count pipeline."""
    job = definitions.defs.get_job_def("unis_cyclecount")
    with mock.patch(
        "sharkninja.third_party_logistics.assets.unis_assets.time.sleep"
    ):
        result = job.execute_in_process(
            resources=definitions.defs.resources,
        )
    assert result.success


def test_unis_inventory(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the UNIS inventory pipeline."""
    shutil.rmtree(unis_inventory._DOWNLOAD_DIR, ignore_errors=True)
    table_handler = _common.TableHandler(
        snowflake_cursor, unis_inventory.DATA_SET_DEF.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def(
        str(unis_inventory.DATA_SET_DEF.data_set_name)
    )
    result = job.execute_in_process(
        partition_key="2025-08-05",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(82_344)


def test_universal() -> None:
    """Tests the Universal pipeline."""
    # Although the job is named "universal_inventory", it collects both
    # inventory and cycle count data.
    job = definitions.defs.get_job_def("universal_inventory")
    with mock.patch(
        "sharkninja.third_party_logistics.assets.universal_assets.time.sleep"
    ):
        result = job.execute_in_process(
            resources=definitions.defs.resources,
        )
    assert result.success
