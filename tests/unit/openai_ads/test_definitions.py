"""Unit tests for the OpenAI Ads constants and Dagster definitions.

They check the AGENTS.md rules for jobs and schedules.
"""

from unittest import mock

import dagster
from sharkninja.common import env_id
from sharkninja.openai_ads import _constants, definitions


class TestAdAccounts:
    """Tests for the per-account naming derived from the account code."""

    def test_all_seven_accounts_present(self) -> None:
        """The module covers exactly the seven SharkNinja ad accounts."""
        codes = [account.code for account in _constants.AD_ACCOUNTS]

        assert codes == ["UK", "US", "CA", "MX", "FR", "DE", "PL"]

    def test_api_key_env_var_names(self) -> None:
        """Each account reads its key from its own env var."""
        env_vars = [
            account.api_key_env_var for account in _constants.AD_ACCOUNTS
        ]

        assert env_vars == [
            "OPENAI_ADS_API_KEY_UK",
            "OPENAI_ADS_API_KEY_US",
            "OPENAI_ADS_API_KEY_CA",
            "OPENAI_ADS_API_KEY_MX",
            "OPENAI_ADS_API_KEY_FR",
            "OPENAI_ADS_API_KEY_DE",
            "OPENAI_ADS_API_KEY_PL",
        ]

    def test_stages_tables_and_prefixes_are_unique_and_environment_scoped(
        self,
    ) -> None:
        """Each account has its own stage, table, and S3 prefix.

        Each prefix starts with the environment path. Dev never writes to prod.
        """
        stages = {account.stage for account in _constants.AD_ACCOUNTS}
        tables = {account.table for account in _constants.AD_ACCOUNTS}
        prefixes = {account.s3_prefix for account in _constants.AD_ACCOUNTS}

        assert (
            len(stages)
            == len(tables)
            == len(prefixes)
            == len(_constants.AD_ACCOUNTS)
        )
        for account in _constants.AD_ACCOUNTS:
            assert account.table == (
                f"OPENAI_ADS.AD_INSIGHTS_DAILY_{account.code}"
            )
            assert account.s3_prefix == (
                f"{env_id.path.as_posix()}/openai_ads/"
                f"ad_insights_{account.slug}"
            )


class TestApiLimits:
    """Tests for the documented API ceilings."""

    def test_page_size_within_api_limit(self) -> None:
        """The API rejects a limit above 2000."""
        assert 1 <= _constants.PAGE_SIZE <= 2000

    def test_requests_and_history_within_api_limits(self) -> None:
        """A request spans 365 days or fewer. History reaches 5 years back."""
        assert _constants.MAX_REQUEST_DAYS <= 365
        assert _constants.MAX_HISTORY_DAYS <= 5 * 365
        assert _constants.RESTATEMENT_DAYS < _constants.MAX_REQUEST_DAYS


class TestDefinitions:
    """Tests for the assembled Dagster definitions."""

    def test_one_self_contained_asset_per_account(self) -> None:
        """Each account loads through one asset with no upstream asset.

        All runs share the IO manager key of an unpartitioned asset.
        """
        keys = {asset.key.to_user_string() for asset in definitions.all_assets}

        assert keys == {
            account.asset_name for account in _constants.AD_ACCOUNTS
        }
        assert len(keys) == len(_constants.AD_ACCOUNTS)
        for asset in definitions.all_assets:
            assert not set(asset.dependency_keys)

    def test_one_job_per_account_selects_only_its_asset(self) -> None:
        """Each market runs, fails and re-runs on its own job."""
        jobs = {job.name: job for job in definitions.ad_insights_jobs}

        assert len(jobs) == len(_constants.AD_ACCOUNTS)
        for account in _constants.AD_ACCOUNTS:
            job = jobs[f"openai_ads_ad_insights_{account.slug}"]
            assert job.selection.resolve(definitions.all_assets) == {
                dagster.AssetKey(account.asset_name)
            }
            assert (job.tags or {}).get("domain") == str(_constants.DOMAIN)

    def test_every_job_has_a_schedule_that_respects_the_environment(
        self,
    ) -> None:
        """Each job runs daily, stopped in dev and running in stg and prod."""
        scheduled = {
            schedule.job_name for schedule in definitions.ad_insights_schedules
        }

        assert scheduled == {job.name for job in definitions.ad_insights_jobs}
        for schedule in definitions.ad_insights_schedules:
            assert schedule.default_status == env_id.default_schedule_status
            assert schedule.cron_schedule == _constants.SCHEDULE_CRON
            assert schedule.execution_timezone == _constants.TIMEZONE

    def test_definitions_load_with_every_job_and_schedule(self) -> None:
        """Job, schedule and asset names resolve together without clashes."""
        with_resources = dagster.Definitions.merge(
            definitions.defs,
            dagster.Definitions(
                resources={
                    "snowflake": mock.MagicMock(),
                    "new_s3_resource": mock.MagicMock(),
                }
            ),
        )

        dagster.Definitions.validate_loadable(with_resources)
        assert list(definitions.defs.jobs or []) == (
            definitions.ad_insights_jobs
        )
        assert list(definitions.defs.schedules or []) == (
            definitions.ad_insights_schedules
        )
