"""Unit tests for sharkninja.meltwater.definitions and constants.

The module's Definitions deliberately bind no resources; snowflake /
new_s3_resource are provided only when merged at the root (mirroring haus and
claude_analytics). These tests therefore inspect the asset, job, and schedule
objects directly rather than resolving the job.
"""

import contextlib
import datetime
from collections.abc import Generator, Iterator
from typing import Union, cast
from unittest.mock import patch

import pytest

import dagster
from sharkninja.common import env_id
from sharkninja.meltwater import _constants, definitions
from sharkninja.meltwater.partitions import daily_partitions_def

_EXPECTED_ASSETS = {
    "meltwater_searches",
    "meltwater_searches_file_s3",
    "meltwater_searches_snowflake",
    "meltwater_analytics",
    "meltwater_analytics_file_s3",
    "meltwater_analytics_snowflake",
    "meltwater_engagement",
    "meltwater_engagement_file_s3",
    "meltwater_engagement_snowflake",
    "meltwater_top_analytics",
    "meltwater_top_analytics_file_s3",
    "meltwater_top_analytics_snowflake",
}


def _evaluate(
    context: dagster.ScheduleEvaluationContext,
) -> list[Union[dagster.RunRequest, dagster.SkipReason]]:
    """The schedule's yields as a concrete list.

    The decorator widens the return type to a union covering every shape a
    schedule may return, so narrow it once here rather than at each call site.
    """
    result = definitions.meltwater_daily_schedule(context)
    return list(
        cast(Iterator[Union[dagster.RunRequest, dagster.SkipReason]], result)
    )


class TestConstants:
    """The module's constants are defined and self-consistent."""

    def test_schema_and_tables(self) -> None:
        """Tables and stages live under the MELTWATER schema."""
        assert _constants.SCHEMA_NAME == "MELTWATER"
        for name in (
            _constants.SEARCHES_TABLE,
            _constants.SEARCH_ANALYTICS_TABLE,
            _constants.SEARCHES_STAGE,
            _constants.SEARCH_ANALYTICS_STAGE,
        ):
            assert name.startswith("MELTWATER.")

    def test_no_database_in_object_names(self) -> None:
        """The database comes from SNOWFLAKE_DATABASE, never a constant."""
        for name in (
            _constants.SEARCHES_TABLE,
            _constants.SEARCH_ANALYTICS_TABLE,
        ):
            assert name.count(".") == 1

    def test_endpoints_under_the_published_base_url(self) -> None:
        """Endpoints are built on the documented Meltwater host."""
        assert _constants.API_BASE_URL == "https://api.meltwater.com"
        assert _constants.SEARCHES_ENDPOINT == (
            "https://api.meltwater.com/v3/searches"
        )
        assert _constants.ANALYTICS_ENDPOINT_TEMPLATE.format("77") == (
            "https://api.meltwater.com/v3/analytics/77"
        )

    def test_credential_env_var_name_only(self) -> None:
        """Only the env var NAME is stored, never a token value."""
        assert _constants.API_KEY_ENV_VAR == "MELTWATER_API_TOKEN"
        assert _constants.API_KEY_HEADER == "apikey"

    def test_markets_use_iso_alpha_2_codes(self) -> None:
        """The United Kingdom is GB, not UK."""
        assert _constants.COUNTRIES == ("US", "GB", "DE", "FR")
        assert "UK" not in _constants.COUNTRIES

    def test_detail_scopes_are_a_subset_of_every_scope(self) -> None:
        """The new tables cover fewer markets, never different ones."""
        assert set(_constants.DETAIL_COUNTRY_SCOPES) <= set(
            _constants.COUNTRY_SCOPES
        )
        assert (
            _constants.DETAIL_COUNTRY_SCOPES[0]
            == _constants.ALL_COUNTRIES_SCOPE
        )

    def test_country_scopes_lead_with_the_unfiltered_scope(self) -> None:
        """ALL precedes the markets, and is added exactly once."""
        assert _constants.COUNTRY_SCOPES[0] == _constants.ALL_COUNTRIES_SCOPE
        assert len(_constants.COUNTRY_SCOPES) == len(_constants.COUNTRIES) + 1

    def test_daily_cap_matches_the_contract(self) -> None:
        """SharkNinja's Meltwater contract allows 500 calls per day."""
        assert _constants.MAX_DAILY_API_CALLS == 500

    def test_throttle_respects_the_per_second_and_per_minute_tiers(
        self,
    ) -> None:
        """The inter-request floor caps the rate under 5/second and 100/minute."""
        interval = _constants.MIN_REQUEST_INTERVAL_SECONDS
        assert 1 / interval <= 5
        assert 60 / interval <= 100

    def test_daily_cap_is_what_protects_the_hourly_tier(self) -> None:
        """The throttle alone does not cover the 2000/hour tier; the cap does.

        3600/0.7 is roughly 5100 calls an hour, well over the observed 2000
        limit, so the only reason that tier is unreachable is that a run can
        never make more than MAX_DAILY_API_CALLS calls in total. Raising the
        daily cap above the hourly limit would silently remove that protection
        and require a larger inter-request interval, so pin it here.
        """
        hourly_limit = 2000
        interval = _constants.MIN_REQUEST_INTERVAL_SECONDS
        assert 3600 / interval > hourly_limit, (
            "the throttle now covers the hourly tier on its own; update the "
            "reasoning in _constants.py"
        )
        assert _constants.MAX_DAILY_API_CALLS <= hourly_limit

    def test_api_timezone_is_utc(self) -> None:
        """UTC avoids the 23/25-hour days a locale timezone can produce."""
        assert _constants.API_TIMEZONE == "UTC"


class TestPartitions:
    """Partitions align with the window sent to the API."""

    def test_partitioned_daily_in_utc(self) -> None:
        """Partition boundaries match the tz=UTC sent to the analytics API."""
        assert daily_partitions_def.timezone == "UTC"
        assert (
            daily_partitions_def.start.strftime(_constants.DATE_FORMAT)
            == _constants.PARTITION_START_DATE
        )


class TestDefinitions:
    """The definitions object exposes the expected assets, job, and schedule."""

    def test_exports_every_chain(self) -> None:
        """Every asset across the four chains is loaded."""
        keys = {
            key.to_python_identifier()
            for asset_def in definitions.all_assets
            for key in asset_def.keys
        }
        assert keys == _EXPECTED_ASSETS

    @pytest.mark.parametrize(
        ("asset_name", "waits_for"),
        [
            ("meltwater_engagement", "meltwater_analytics"),
            ("meltwater_top_analytics", "meltwater_engagement"),
        ],
    )
    def test_the_fan_outs_cannot_run_at_once(
        self, asset_name: str, waits_for: str
    ) -> None:
        """Each fan-out waits for the last, so the API sees one caller.

        Run together they would exceed the 100 requests a minute allowed.
        """
        asset_def = next(
            a
            for a in definitions.all_assets
            if asset_name in {k.to_python_identifier() for k in a.keys}
        )
        deps = {k.to_python_identifier() for k in asset_def.dependency_keys}
        assert waits_for in deps

    def test_every_asset_is_partitioned(self) -> None:
        """A partitioned job requires every asset to share the partitions def."""
        for asset_def in definitions.all_assets:
            assert asset_def.partitions_def == daily_partitions_def

    def test_job_is_domain_prefixed(self) -> None:
        """The job uses the common helper's domain-prefixed name."""
        assert definitions.meltwater_job.name == "meltwater_ingest"

    def test_job_carries_the_domain_tag(self) -> None:
        """The common helper tags the job with its domain."""
        tags = definitions.meltwater_job.tags
        assert tags is not None
        assert tags["domain"] == "meltwater"

    def test_every_asset_is_covered_by_the_job(self) -> None:
        """No asset is left unschedulable."""
        selection = definitions.meltwater_job.selection
        assert selection is not None
        resolved = {
            key.to_python_identifier()
            for key in selection.resolve(list(definitions.all_assets))
        }
        assert resolved == _EXPECTED_ASSETS

    def test_schedule_registered(self) -> None:
        """A daily schedule is registered for the partitioned job."""
        schedule = definitions.meltwater_daily_schedule
        assert schedule.name == "meltwater_daily_schedule"
        assert schedule.cron_schedule == _constants.SCHEDULE_CRON

    def test_schedule_runs_in_the_partition_timezone(self) -> None:
        """Tick times and partition boundaries share one timezone."""
        assert (
            definitions.meltwater_daily_schedule.execution_timezone
            == _constants.PARTITION_TIMEZONE
        )

    def test_schedule_respects_the_environment(self) -> None:
        """The schedule is STOPPED in DEV and RUNNING in STG/PROD."""
        assert (
            definitions.meltwater_daily_schedule.default_status
            == env_id.default_schedule_status
        )
        assert isinstance(
            definitions.meltwater_daily_schedule.default_status,
            dagster.DefaultScheduleStatus,
        )


class TestScheduleEvaluation:
    """The schedule yields one RunRequest for the newest partition."""

    # A partition range owned by these tests, so the assertions can name real
    # dates without going stale when PARTITION_START_DATE moves in production.
    # That constant is covered separately, by TestPartitions.
    _TEST_PARTITIONS = dagster.DailyPartitionsDefinition(
        start_date="2026-01-01",
        timezone=_constants.PARTITION_TIMEZONE,
        end_offset=0,
    )

    @contextlib.contextmanager
    def _context(
        self, tick: datetime.datetime
    ) -> Generator[dagster.ScheduleEvaluationContext, None, None]:
        """A real ScheduleEvaluationContext at a fixed tick, over a fixed range."""
        with patch.object(
            definitions, "daily_partitions_def", self._TEST_PARTITIONS
        ):
            yield dagster.build_schedule_context(scheduled_execution_time=tick)

    @staticmethod
    def _tick(year: int, month: int, day: int) -> datetime.datetime:
        """A 06:00 UTC schedule tick on the given day."""
        return datetime.datetime(
            year, month, day, 6, 0, tzinfo=datetime.timezone.utc
        )

    def test_yields_one_run_request_for_the_newest_partition(self) -> None:
        """A tick asks for yesterday, the newest complete UTC day."""
        with self._context(self._tick(2026, 1, 3)) as ctx:
            results = _evaluate(ctx)
        assert len(results) == 1
        request = results[0]
        assert isinstance(request, dagster.RunRequest)
        assert request.partition_key == "2026-01-02"

    def test_run_key_includes_the_tick_date(self) -> None:
        """A later tick can retry a partition whose earlier run failed.

        Keying on the partition alone would let one failed attempt suppress
        every subsequent retry.
        """
        with self._context(self._tick(2026, 1, 3)) as ctx:
            results = _evaluate(ctx)
        request = results[0]
        assert isinstance(request, dagster.RunRequest)
        assert request.run_key == "2026-01-03_2026-01-02"

    def test_skips_before_the_partition_start_date(self) -> None:
        """A tick earlier than the start date yields a SkipReason, not a run."""
        with self._context(self._tick(2025, 12, 1)) as ctx:
            results = _evaluate(ctx)
        assert len(results) == 1
        assert isinstance(results[0], dagster.SkipReason)

    def test_does_not_check_materialized_partitions(self) -> None:
        """The schedule requests the newest partition unconditionally.

        Gap recovery was deliberately removed: a missed date is not
        re-requested automatically and needs a manual backfill.
        """
        with self._context(
            datetime.datetime(2026, 7, 30, 4, 0, tzinfo=datetime.timezone.utc)
        ) as ctx:
            with patch.object(
                dagster.DagsterInstance, "get_materialized_partitions"
            ) as mock_check:
                _evaluate(ctx)
        mock_check.assert_not_called()
