"""In this module are end-to-end tests for the package `commerce_iq`."""

from typing import Final

import pytest

from sharkninja import definitions
from sharkninja.commerce_iq import _constants

_TABLE_NAMES: Final = (
    "FINAL_SNS_DATA",
    "REVENUE_LOST_METRICS",
    "MS_ESTIMATIONS_METADATA",
    "MS_ASIN_WEEKLY_COMBINED_SHARE_DATA_CA",
    "MS_ESTIMATIONS_METADATA_CA",
)
_HAS_FEED_DATE: Final = (
    "FINAL_SNS_DATA",
    "REVENUE_LOST_METRICS",
)


def test_commerce_iq_data_sync_job(capsys: pytest.CaptureFixture[str]) -> None:
    """Tests `commerce_iq_data_sync_job`."""
    # The Dagster job operates on the assumption that the schema exists.
    assert isinstance(definitions.defs.resources, dict)
    resources: dict = definitions.defs.resources
    # pylint: disable=unsubscriptable-object
    resource = resources["snowflake_us"]
    # pylint: enable=unsubscriptable-object
    with resource.process_config_and_initialize().get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                f"CREATE SCHEMA IF NOT EXISTS {_constants.GROUP_NAME};"
            )
    job = definitions.defs.get_job_def("commerce_iq_data_sync_job")
    result = job.execute_in_process(
        resources=definitions.defs.resources,
    )
    assert result.success
    captured = capsys.readouterr()
    assert (
        captured.err.count(
            f"Creating tables in database {connection.database}"
        )
        == 2
    )
    for table_name in _TABLE_NAMES:
        assert f"Creating table commerce_iq.{table_name}" in captured.err
        assert f"Table {table_name} successfully created." in captured.err
        if table_name in _HAS_FEED_DATE:
            assert (
                f"Max feed_date in commerce_iq.{table_name}: 202"
                in captured.err
            )
