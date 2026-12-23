"""Unit tests for APAC Supply Chain Dagster definitions."""

from dagster import Definitions
from sharkninja.apac_supply_chain.definitions import defs


def test_definitions_exists():
    """Ensure defs is a Definitions instance."""
    assert isinstance(defs, Definitions)

    # Convert jobs to list for safe checks
    jobs = list(defs.jobs) if defs.jobs else []

    # Validate jobs exist
    assert len(jobs) > 0, "No jobs found in defs"
    # Check for expected job names
    job_names = [job.name for job in jobs]
    # Verify at least one of the expected jobs exists
    expected_jobs = [
        "apac_cbom_refresh_job",
        "apac_supplier_mapping_refresh_job",
        "apac_fpo_history_refresh_job",
    ]
    assert any(
        job in job_names for job in expected_jobs
    ), f"No expected jobs found. Available: {job_names}"
