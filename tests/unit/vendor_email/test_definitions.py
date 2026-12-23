"""Tests that the vendor_email jobs, assets and sensor are registered."""

import pytest

import dagster
from sharkninja.common import env_id
from sharkninja.vendor_email import _graph, catalog
from sharkninja.vendor_email import definitions as vendor_email_definitions
from sharkninja.vendor_email import sensors
from sharkninja.vendor_email.assets import _factory
from tests.unit.vendor_email import _definitions


def test_every_job_builds_in_one_repository() -> None:
    """Op and job names must be unique, including Dagster's implicit asset
    job, or the code location will not load."""
    jobs = _definitions.DEFS.get_repository_def().get_all_jobs()
    assert "vendor_email_quarantine" in {job.name for job in jobs}


def test_the_quarantine_job_holds_its_asset() -> None:
    """Every asset belongs to a job."""
    job = _definitions.DEFS.resolve_job_def("vendor_email_quarantine")
    assert job.has_node_named("vendor_email_quarantine_raw_in_s3")


def test_every_feed_has_a_job_holding_its_two_assets() -> None:
    """One job per feed, so runs, retries and history stay per feed."""
    for feed in catalog.FEEDS:
        job = _definitions.DEFS.resolve_job_def(f"vendor_email_{feed.feed_id}")
        for name in _factory.asset_names(feed):
            assert job.has_node_named(name)


def test_the_sensor_follows_this_environments_status() -> None:
    """The registered sensor takes its status from the PROD-only rule."""
    sensor = _definitions.DEFS.resolve_sensor_def("vendor_email_sensor")
    assert sensor.default_status == sensors.default_status(env_id.environment)
    assert "vendor_email_quarantine" in {job.name for job in sensor.jobs}


@pytest.mark.parametrize(
    ("environment", "expected"),
    [
        (env_id.Environment.PROD, dagster.DefaultSensorStatus.RUNNING),
        (env_id.Environment.STG, dagster.DefaultSensorStatus.STOPPED),
        (env_id.Environment.DEV, dagster.DefaultSensorStatus.STOPPED),
    ],
)
def test_the_sensor_runs_by_default_only_in_prod(
    environment: env_id.Environment,
    expected: dagster.DefaultSensorStatus,
) -> None:
    """A branch deployment (STG) must not start reading the shared
    mailbox by default."""
    assert sensors.default_status(environment) == expected


def test_the_sensor_is_only_given_a_reader() -> None:
    """Someone can start the sensor in a branch deployment, where it reads
    the PROD mailbox. Its client therefore has no method that writes."""
    sensor = _definitions.DEFS.resolve_sensor_def("vendor_email_sensor")
    assert sensor.required_resource_keys == {"vendor_email_reader"}
    reader = (vendor_email_definitions.defs.resources or {})[
        "vendor_email_reader"
    ]
    assert isinstance(reader, _graph.MailReader)
    assert not isinstance(reader, _graph.MailMover)
