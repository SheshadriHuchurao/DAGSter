"""Unit tests for OMD Dagster definitions."""

import dagster
from sharkninja.common import env_id
from sharkninja.omd_media import _constants, definitions


class TestOmdConstants:
    """Tests for OMD module constants."""

    def test_domain_name(self) -> None:
        """Domain name resolves to omd_media."""
        assert str(_constants.DOMAIN) == "omd_media"

    def test_schema_is_media_marketing(self) -> None:
        """Target schema is MEDIA_MARKETING."""
        assert _constants.SCHEMA == "MEDIA_MARKETING"

    def test_table_name(self) -> None:
        """Target table is OMD."""
        assert _constants.TABLE == "OMD"

    def test_cron_schedule(self) -> None:
        """Schedule fires daily at 04:00."""
        assert _constants.CRON_SCHEDULE == "0 4 * * *"


class TestOmdDefinitions:
    """Tests for the OMD Dagster definitions wiring."""

    def test_defs_object_exists(self) -> None:
        """The module exposes a valid Definitions object."""
        assert isinstance(definitions.defs, dagster.Definitions)

    def test_has_one_asset(self) -> None:
        """Exactly one asset is loaded."""
        omd_media_assets = definitions.all_assets
        assert len(omd_media_assets) == 1

    def test_asset_group_matches_constant(self) -> None:
        """The asset belongs to the expected group."""
        omd_spec = definitions.all_assets[0]
        assert omd_spec.group_names_by_key
        omd_groups = set(omd_spec.group_names_by_key.values())
        assert _constants.GROUP_NAME in omd_groups

    def test_has_one_job(self) -> None:
        """Exactly one job is registered."""
        omd_media_jobs = definitions.all_jobs
        assert len(omd_media_jobs) == 1

    def test_job_name_starts_with_domain(self) -> None:
        """Job name is prefixed with the domain constant."""
        omd_job = definitions.all_jobs[0]
        assert omd_job.name.startswith(str(_constants.DOMAIN))

    def test_has_one_schedule(self) -> None:
        """Exactly one schedule is registered."""
        omd_media_schedules = definitions.all_schedules
        assert len(omd_media_schedules) == 1

    def test_schedule_cron(self) -> None:
        """Schedule cron matches the constant."""
        omd_schedule = definitions.all_schedules[0]
        assert omd_schedule.cron_schedule == _constants.CRON_SCHEDULE

    def test_schedule_uses_env_default_status(self) -> None:
        """Schedule default_status respects the environment gate."""
        omd_schedule = definitions.all_schedules[0]
        assert omd_schedule.default_status == env_id.default_schedule_status

    def test_schedule_timezone(self) -> None:
        """Schedule runs in the configured timezone."""
        omd_schedule = definitions.all_schedules[0]
        assert omd_schedule.execution_timezone == _constants.CRON_TIMEZONE
