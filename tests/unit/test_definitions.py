"""In this module are tests for the module `definitions`."""

from sharkninja import definitions


def test_loading_job() -> None:
    """Tests that a job can be loaded."""
    job = definitions.defs.get_job_def("dtc_pricing_promo")
    assert job is not None
    # assert job.has_node_named("engagement_reports_table")
    # assert job.has_node_named("survey_api_responses")
    # assert not job.has_node_named("time_sheets_json")
