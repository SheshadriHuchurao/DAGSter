"""Unit tests for sharkninja.haus.definitions and constants.

The module's Definitions deliberately bind no resources; snowflake /
new_s3_resource are provided only when merged at the root
(mirroring claude_analytics). These tests therefore inspect the asset, job, and
schedule objects directly rather than resolving the job (which would require
those resources to be bound).
"""

from sharkninja.haus import _constants, definitions


class TestConstants:
    """The module's constants are defined and self-consistent."""

    def test_schema_and_table(self) -> None:
        """Table and stage live under the HAUS schema."""
        assert _constants.SCHEMA_NAME == "HAUS"
        assert _constants.EXPERIMENTS_TABLE.startswith("HAUS.")
        assert _constants.EXPERIMENTS_STAGE.startswith("HAUS.")

    def test_api_endpoint_under_base_url(self) -> None:
        """The experiments endpoint is built on the published Haus domain."""
        assert _constants.API_BASE_URL == "https://geolift.apis.haus"
        assert _constants.EXPERIMENTS_ENDPOINT == (
            "https://geolift.apis.haus/v1/experiments"
        )

    def test_credential_env_var_names_only(self) -> None:
        """Only env var NAMES are stored for the secret token pair."""
        assert _constants.TOKEN_ID_ENV_VAR == "HAUS_TOKEN_ID"
        assert _constants.TOKEN_SECRET_ENV_VAR == "HAUS_TOKEN_SECRET"


class TestDefinitions:
    """The definitions object exposes the expected assets, job, and schedule."""

    def test_defs_exist(self) -> None:
        """defs is constructed."""
        assert definitions.defs is not None

    def test_exports_four_assets(self) -> None:
        """The four-step chain is loaded."""
        keys = {
            key.to_python_identifier()
            for asset_def in definitions.all_assets
            for key in asset_def.keys
        }
        assert "haus_experiments_fetch" in keys
        assert "haus_experiments_in_s3" in keys
        assert "haus_experiments_snowflake_stage" in keys
        assert "haus_load_experiments_to_snowflake" in keys

    def test_job_is_domain_prefixed(self) -> None:
        """The job uses the common helper's domain-prefixed name."""
        assert definitions.haus_job.name == "haus_ingest"

    def test_daily_schedule_registered(self) -> None:
        """A daily 00:00 ET schedule is registered."""
        assert definitions.haus_schedule.name == "haus_daily_schedule"
        assert definitions.haus_schedule.cron_schedule == "0 0 * * *"


class TestPlanScenariosDefinitions:
    """Definitions register the plan scenarios assets, job, and schedule."""

    def test_plan_scenarios_objects_under_haus_schema(self) -> None:
        """Table and stage live under the HAUS schema."""
        assert _constants.PLAN_SCENARIOS_TABLE == "HAUS.PLAN_SCENARIOS"
        assert _constants.PLAN_SCENARIOS_STAGE.startswith("HAUS.")
        assert _constants.PLANS_TOKEN_ENV_VAR == "HAUS_PLANS_TOKEN"

    def test_assets_are_covered_by_the_job(self) -> None:
        """Both assets are exported and selected by the domain-prefixed job."""
        keys = {
            key.to_python_identifier()
            for asset_def in definitions.plan_scenarios_assets
            for key in asset_def.keys
        }
        assert keys == {
            "haus_plan_scenarios_in_s3",
            "haus_load_plan_scenarios_to_snowflake",
        }
        assert definitions.haus_plan_scenarios_job.name == (
            "haus_plan_scenarios"
        )

    def test_weekly_monday_schedule_registered(self) -> None:
        """A Monday 06:00 ET schedule runs the plan scenarios job."""
        schedule = definitions.haus_plan_scenarios_schedule
        assert schedule.name == "haus_plan_scenarios_weekly_schedule"
        assert schedule.cron_schedule == "0 6 * * 1"


class TestPastPerformanceDefinitions:
    """Definitions register the past performance assets, job, and schedule."""

    def test_past_performance_objects_under_haus_schema(self) -> None:
        """Table and stage live under the HAUS schema."""
        assert _constants.PAST_PERFORMANCE_TABLE == "HAUS.PAST_PERFORMANCE"
        assert _constants.PAST_PERFORMANCE_STAGE.startswith("HAUS.")
        assert _constants.PAST_PERFORMANCE_TOKEN_ENV_VAR == (
            "HAUS_PAST_PERFORMANCE_TOKEN"
        )

    def test_assets_are_covered_by_the_job(self) -> None:
        """Both assets are exported and selected by the domain-prefixed job."""
        keys = {
            key.to_python_identifier()
            for asset_def in definitions.past_performance_assets
            for key in asset_def.keys
        }
        assert keys == {
            "haus_past_performance_in_s3",
            "haus_load_past_performance_to_snowflake",
        }
        assert definitions.haus_past_performance_job.name == (
            "haus_past_performance"
        )

    def test_weekly_monday_schedule_after_plan_scenarios(self) -> None:
        """A Monday 07:00 ET schedule runs after the 06:00 plan scenarios run."""
        schedule = definitions.haus_past_performance_schedule
        assert schedule.name == "haus_past_performance_weekly_schedule"
        assert schedule.cron_schedule == "0 7 * * 1"
