"""Unit tests for Havas Spyne Dagster definitions."""

import dagster
from sharkninja.common import env_id
from sharkninja.havas_spyne import _constants, definitions


class TestHavasSpyneConstants:
    """Tests for Havas Spyne module constants."""

    def test_domain_name(self) -> None:
        """Domain name resolves to havas_spyne."""
        assert str(_constants.DOMAIN) == "havas_spyne"

    def test_schema_is_media_marketing(self) -> None:
        """Target schema is MEDIA_MARKETING."""
        assert _constants.SCHEMA == "MEDIA_MARKETING"

    def test_table_name(self) -> None:
        """Target table is HAVAS_SPYNE."""
        assert _constants.TABLE == "HAVAS_SPYNE"

    def test_cron_schedule(self) -> None:
        """Schedule fires daily at 04:30."""
        assert _constants.CRON_SCHEDULE == "30 4 * * *"


class TestHavasSpyneDefinitions:
    """Tests for the Havas Spyne Dagster definitions wiring."""

    def test_defs_object_exists(self) -> None:
        """The module exposes a valid Definitions object."""
        assert isinstance(definitions.defs, dagster.Definitions)

    def test_has_one_asset(self) -> None:
        """Exactly one asset is loaded."""
        havas_assets = definitions.all_assets
        assert len(havas_assets) == 1

    def test_asset_group_matches_constant(self) -> None:
        """The asset belongs to the expected group."""
        havas_spec = definitions.all_assets[0]
        assert havas_spec.group_names_by_key
        havas_groups = set(havas_spec.group_names_by_key.values())
        assert _constants.GROUP_NAME in havas_groups

    def test_has_one_job(self) -> None:
        """Exactly one job is registered."""
        havas_jobs = definitions.all_jobs
        assert len(havas_jobs) == 1

    def test_job_name_starts_with_domain(self) -> None:
        """Job name is prefixed with the domain constant."""
        havas_job = definitions.all_jobs[0]
        assert havas_job.name.startswith(str(_constants.DOMAIN))

    def test_has_one_schedule(self) -> None:
        """Exactly one schedule is registered."""
        havas_schedules = definitions.all_schedules
        assert len(havas_schedules) == 1

    def test_schedule_cron(self) -> None:
        """Schedule cron matches the constant."""
        havas_schedule = definitions.all_schedules[0]
        assert havas_schedule.cron_schedule == _constants.CRON_SCHEDULE

    def test_schedule_uses_env_default_status(self) -> None:
        """Schedule default_status respects the environment gate."""
        havas_schedule = definitions.all_schedules[0]
        assert havas_schedule.default_status == env_id.default_schedule_status

    def test_schedule_timezone(self) -> None:
        """Schedule runs in the configured timezone."""
        havas_schedule = definitions.all_schedules[0]
        assert havas_schedule.execution_timezone == _constants.CRON_TIMEZONE
