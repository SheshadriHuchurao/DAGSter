"""Tests for the FrontRow ingestion project definitions."""

from typing import Any, cast

import pytest

import dagster
from sharkninja.common import env_id
from sharkninja.frontrow import _constants as constants
from sharkninja.frontrow import definitions
from sharkninja.frontrow.assets import frontrow_ingestion

_EXPECTED_FEEDS = {
    "eu_media",
    "eu_sales",
    "eu_currency_rates",
    "eu_dsp_asin_perf",
    "eu_asin_sku",
    "na_media",
    "na_sales",
    "na_currency_rates",
    "na_dsp_asin_perf",
    "na_asin_sku",
}


def _get_schedule() -> dagster.ScheduleDefinition:
    """Returns the FrontRow daily schedule from the definitions object."""
    schedule = next(
        (
            s
            for s in (definitions.defs.schedules or [])
            if s.name == "frontrow_daily_schedule"
        ),
        None,
    )
    assert (
        schedule is not None
    ), "frontrow_daily_schedule not found in definitions"
    return cast(dagster.ScheduleDefinition, schedule)


def test_frontrow_schedule_cron_and_timezone() -> None:
    """Schedule runs at 05:30 Eastern, after the ~05:00 ET NA drop."""
    schedule = _get_schedule()
    assert schedule.cron_schedule == "30 5 * * *"
    assert schedule.execution_timezone == "America/New_York"


def test_frontrow_schedule_uses_env_aware_default_status() -> None:
    """Schedule follows the env-aware default status (RUNNING prod, STOPPED dev)."""
    schedule = _get_schedule()
    assert schedule.default_status == env_id.default_schedule_status


def test_frontrow_schedule_targets_ingest_job() -> None:
    """Schedule triggers the frontrow_ingest job."""
    schedule = _get_schedule()
    assert schedule.job_name == "frontrow_ingest"


def test_frontrow_ingest_job_defined() -> None:
    """The frontrow_ingest job is registered in the definitions object."""
    job_names = {job.name for job in (definitions.defs.jobs or [])}
    assert "frontrow_ingest" in job_names


def test_one_asset_per_feed_behind_the_shared_schema_asset() -> None:
    """Every feed has an ingestion asset and nothing else is loaded."""
    asset_names = {asset.key.path[-1] for asset in frontrow_ingestion.ASSETS}
    assert asset_names == _EXPECTED_FEEDS | {"frontrow_setup"}


def test_the_job_materializes_the_shared_schema_asset() -> None:
    """The job has to create the schema before any feed loads into it.

    The job is still unresolved here -- resolving it needs the resources the
    top-level definitions supply -- so its asset selection is read directly.
    """
    job = cast(Any, next(iter(definitions.defs.jobs or [])))
    selected = job.selection.resolve(frontrow_ingestion.ASSETS)
    assert frontrow_ingestion.frontrow_setup.key in selected
    assert len(selected) == len(constants.FEEDS) + 1


def test_every_feed_depends_on_the_shared_schema_asset() -> None:
    """Without the dep a feed could run before its schema exists."""
    schema_key = frontrow_ingestion.frontrow_setup.key
    feed_assets = [a for a in frontrow_ingestion.ASSETS if a.key != schema_key]
    assert len(feed_assets) == len(constants.FEEDS)
    for asset in feed_assets:
        assert asset.asset_deps[asset.key] == {schema_key}


def test_asset_keys_carry_no_prefix() -> None:
    """An asset key is the bare table name, as everywhere else in the repo.

    No module here prefixes its keys with the Snowflake database and schema.
    Those are fixed by the connection and create_and_set_schema, so encoding
    them in the key only made the step names longer.
    """
    for asset in frontrow_ingestion.ASSETS:
        assert len(asset.key.path) == 1


def test_feed_names_are_unique() -> None:
    """Feed names double as table names, so they must not collide."""
    names = [feed.name for feed in constants.FEEDS]
    assert len(names) == len(set(names))
    assert set(names) == _EXPECTED_FEEDS


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_prefix_targets_a_live_dataset_directory(feed: constants.Feed) -> None:
    """Prefixes point at a production dataset dir, never a zone root.

    ``one-off-test`` is a sibling of ``daily-media-and-sales`` holding the
    vendor's own test artefacts, and ``schema-test`` is the dead pre-production
    prefix. Both must stay out of the stages.
    """
    assert feed.prefix.startswith("frontrow-prod/")
    assert "/daily-media-and-sales/" in feed.prefix
    assert "one-off-test" not in feed.prefix
    assert "schema-test" not in feed.prefix


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_prefix_has_no_trailing_slash(feed: constants.Feed) -> None:
    """The shared create_or_replace_stage script appends the slash itself."""
    assert not feed.prefix.endswith("/")


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_feed_has_a_key(feed: constants.Feed) -> None:
    """Every feed merges on at least one column, with unique column names."""
    assert feed.key
    names = [column.name for column in feed.key]
    assert len(names) == len(set(names))


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_landing_table_is_distinct_from_the_target(
    feed: constants.Feed,
) -> None:
    """COPY INTO and MERGE must not target the same table."""
    assert feed.landing_table != feed.name


def test_daily_feeds_key_on_report_date() -> None:
    """Media, sales and currency rates are keyed per report date."""
    for feed in constants.FEEDS:
        if feed.name.endswith("asin_sku"):
            assert constants.REPORT_DATE not in feed.key
        else:
            assert constants.REPORT_DATE in feed.key
