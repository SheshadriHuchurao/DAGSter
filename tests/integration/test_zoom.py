"""In this package are integration tests for the package `zoom`."""

import dotenv
import pytest

import dagster
from sharkninja import definitions
from sharkninja.zoom.assets import engagement_report


def test_duplicate_engagement_record(capsys: pytest.CaptureFixture) -> None:
    """Tests that a duplicate engagement record is logged and dropped."""
    dotenv.load_dotenv()
    result = dagster.materialize(
        [engagement_report.engagement_reports_json],
        partition_key="2024-10-08",
        resources=definitions.defs.resources,
    )
    assert result.success
    output = result.output_for_node("engagement_reports_json")
    assert len(output) == 17439
    captured = capsys.readouterr()
    lines = captured.err.split("\n")
    found = False
    for line in lines:
        if found:
            assert line == "Engagement ID: E-ox-vlSQw2yn18xI3fThQ"
            break
        if "The Zoom API has returned a duplicate record." in line:
            assert "WARNING" in line
            found = True
    assert found
