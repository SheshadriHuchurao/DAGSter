"""In this package are integration tests for the package `gfk`."""

import datetime
from unittest import mock

import dotenv
import pytest

from sharkninja import definitions
from tests.common import gfk


@pytest.mark.usefixtures("remove_gfk_csv_files")
def test_weekly() -> None:
    """Tests the weekly pipeline."""
    timestamp = datetime.datetime.now()
    with mock.patch(
        "sharkninja.gfk.assets.weekly._get_current_time",
        return_value=timestamp,
    ):
        dotenv.load_dotenv()
        job = definitions.defs.get_job_def("gfk_weekly")
        result = job.execute_in_process(resources=definitions.defs.resources)
    assert result.success
    gfk.assert_csv_files_have_expected_checksum(
        "065a87db523ee18974991534a7c40c675f5aad2ed1b57b1fb8e4f858184b1273",
        result.run_id,
    )
