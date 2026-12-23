"""Mock tests for sharkninja.adaptive.definitions."""

from sharkninja.adaptive import definitions

# pylint: disable=protected-access


def test_assets_loaded() -> None:
    """All Adaptive assets are loaded into the module-level list."""
    asset_names = {
        a.key.path[-1] for a in definitions._adj_opex_comp_rep_fcst_assets
    }
    assert asset_names == {
        "opex_forecast_login",
        "opex_forecast_open_report",
        "opex_forecast_set_filters",
        "opex_forecast_download_report_file",
        "opex_fcst_reg_gzipped",
        "copy_opex_fcst_s3_bucket",
        "load_opex_fcst_snowflake",
    }


def test_job_defined_with_expected_name_and_partitions() -> None:
    """The Adaptive job is registered on defs with expected name and partitions."""
    # defs.jobs should be iterable and contain our job
    assert definitions.defs.jobs is not None

    jobs = list(definitions.defs.jobs)

    # Build mapping of job name → job for convenience and robustness
    jobs_by_name = {
        getattr(job, "name", None): job
        for job in jobs
        if getattr(job, "name", None) is not None
    }

    expected_name = "adj_open_comp_reg_mon_rpt_forecast"

    # For mypy: show available names as a plain list of strings
    available_names = [str(name) for name in jobs_by_name.keys()]

    # Ensure the job with the expected name exists
    assert (
        expected_name in jobs_by_name
    ), f"Expected job {expected_name!r} not found; got {available_names}"

    job_def = jobs_by_name[expected_name]

    # Instead of a strict isinstance check (Dagster internals can wrap jobs),
    # just validate that it behaves like a job and is partitioned.
    assert hasattr(job_def, "name"), "Job object has no 'name' attribute"
    assert job_def.name == expected_name

    # Sanity: job should be partitioned (e.g. DailyPartitionsDefinition)
    partitions_def = getattr(job_def, "partitions_def", None)
    assert (
        partitions_def is not None
    ), f"Job {expected_name!r} has no partitions_def configured"
