"""Unit tests for Carat Spend Dagster definitions."""

import dagster
from sharkninja.carat import _constants, definitions
from sharkninja.common import env_id


class TestCaratConstants:
    """Tests for Carat Spend module constants."""

    def test_domain_name(self) -> None:
        """Domain name resolves to carat."""
        assert str(_constants.DOMAIN) == "carat"

    def test_schema_is_media_marketing(self) -> None:
        """Target schema is MEDIA_MARKETING."""
        assert _constants.SCHEMA == "MEDIA_MARKETING"

    def test_table_name(self) -> None:
        """Target table is CARAT_SPEND."""
        assert _constants.TABLE == "CARAT_SPEND"

    def test_cron_schedule(self) -> None:
        """Schedule fires daily at 03:30."""
        assert _constants.CRON_SCHEDULE == "30 3 * * *"


class TestCaratDefinitions:
    """Tests for the Carat Spend Dagster definitions wiring."""

    def test_defs_object_exists(self) -> None:
        """The module exposes a valid Definitions object."""
        assert isinstance(definitions.defs, dagster.Definitions)

    def test_has_one_asset(self) -> None:
        """Exactly one asset is loaded."""
        carat_assets = definitions.all_assets
        assert len(carat_assets) == 1

    def test_asset_group_matches_constant(self) -> None:
        """The asset belongs to the expected group."""
        carat_spec = definitions.all_assets[0]
        assert carat_spec.group_names_by_key
        carat_groups = set(carat_spec.group_names_by_key.values())
        assert _constants.GROUP_NAME in carat_groups

    def test_has_one_job(self) -> None:
        """Exactly one job is registered."""
        carat_jobs = definitions.all_jobs
        assert len(carat_jobs) == 1

    def test_job_name_starts_with_domain(self) -> None:
        """Job name is prefixed with the domain constant."""
        carat_job = definitions.all_jobs[0]
        assert carat_job.name.startswith(str(_constants.DOMAIN))

    def test_has_one_schedule(self) -> None:
        """Exactly one schedule is registered."""
        carat_schedules = definitions.all_schedules
        assert len(carat_schedules) == 1

    def test_schedule_cron(self) -> None:
        """Schedule cron matches the constant."""
        carat_schedule = definitions.all_schedules[0]
        assert carat_schedule.cron_schedule == _constants.CRON_SCHEDULE

    def test_schedule_uses_env_default_status(self) -> None:
        """Schedule default_status respects the environment gate."""
        carat_schedule = definitions.all_schedules[0]
        assert carat_schedule.default_status == env_id.default_schedule_status

    def test_schedule_timezone(self) -> None:
        """Schedule runs in the configured timezone."""
        carat_schedule = definitions.all_schedules[0]
        assert carat_schedule.execution_timezone == _constants.CRON_TIMEZONE
