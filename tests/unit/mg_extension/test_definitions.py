"""Unit tests for MG Extension Dagster definitions."""

import re

import dagster
from sharkninja.common import env_id
from sharkninja.mg_extension import _constants, definitions


class TestMgExtensionConstants:
    """Tests for MG Extension module constants."""

    def test_domain_name(self) -> None:
        """Domain name resolves to mg_extension."""
        assert str(_constants.DOMAIN) == "mg_extension"

    def test_schema_is_media_marketing(self) -> None:
        """Target schema is MEDIA_MARKETING."""
        assert _constants.SCHEMA == "MEDIA_MARKETING"

    def test_table_name(self) -> None:
        """Target table is MANNING_GOTTLIEB_EXTENSION."""
        assert _constants.TABLE == "MANNING_GOTTLIEB_EXTENSION"

    def test_cron_schedule(self) -> None:
        """The schedule fires daily at 10:00."""
        assert _constants.CRON_SCHEDULE == "0 10 * * *"

    def test_excel_sheet(self) -> None:
        """The Excel worksheet name is `Sheet`."""
        assert _constants.EXCEL_SHEET == "Sheet"

    def test_excel_header_row(self) -> None:
        """The Excel header row is the first row."""
        assert _constants.EXCEL_HEADER_ROW == 0


class TestFilePattern:
    """Tests for the pattern that matches the names of source files."""

    def test_matches_daily_file(self) -> None:
        """The pattern matches a file with an eight-digit date suffix."""
        name = "Data-Share-Extension-MGxSN-NA-20250101-20261111.xlsx"
        assert re.search(_constants.FILE_PATTERN, name)

    def test_rejects_old_format(self) -> None:
        """The pattern does not match the previous file name format."""
        name = "Data Share Extension MG x SN-NA-20251001-2026-11-17.xlsx"
        assert not re.search(_constants.FILE_PATTERN, name)

    def test_rejects_other_start_date(self) -> None:
        """The pattern only matches files whose data starts on 20250101."""
        name = "Data-Share-Extension-MGxSN-NA-20260101-20261111.xlsx"
        assert not re.search(_constants.FILE_PATTERN, name)

    def test_rejects_other_region(self) -> None:
        """The pattern does not match a file for another region."""
        name = "Data-Share-Extension-MGxSN-EU-20250101-20261111.xlsx"
        assert not re.search(_constants.FILE_PATTERN, name)

    def test_names_sort_by_date(self) -> None:
        """The latest date sorts last, including across a month and year."""
        names = [
            "Data-Share-Extension-MGxSN-NA-20250101-20270105.xlsx",
            "Data-Share-Extension-MGxSN-NA-20250101-20261231.xlsx",
            "Data-Share-Extension-MGxSN-NA-20250101-20261111.xlsx",
        ]
        assert sorted(names)[-1] == names[0]


class TestMgExtensionDefinitions:
    """Tests for the MG Extension Dagster definitions wiring."""

    def test_defs_object_exists(self) -> None:
        """The module exposes a valid Definitions object."""
        assert isinstance(definitions.defs, dagster.Definitions)

    def test_has_one_asset(self) -> None:
        """Exactly one asset is loaded."""
        mg_assets = definitions.all_assets
        assert len(mg_assets) == 1

    def test_asset_group_matches_constant(self) -> None:
        """The asset belongs to the expected group."""
        mg_spec = definitions.all_assets[0]
        assert mg_spec.group_names_by_key
        mg_groups = set(mg_spec.group_names_by_key.values())
        assert _constants.GROUP_NAME in mg_groups

    def test_has_one_job(self) -> None:
        """Exactly one job is registered."""
        mg_jobs = definitions.all_jobs
        assert len(mg_jobs) == 1

    def test_job_name_starts_with_domain(self) -> None:
        """Job name is prefixed with the domain constant."""
        mg_job = definitions.all_jobs[0]
        assert mg_job.name.startswith(str(_constants.DOMAIN))

    def test_has_one_schedule(self) -> None:
        """Exactly one schedule is registered."""
        mg_schedules = definitions.all_schedules
        assert len(mg_schedules) == 1

    def test_schedule_cron(self) -> None:
        """Schedule cron matches the constant."""
        mg_schedule = definitions.all_schedules[0]
        assert mg_schedule.cron_schedule == _constants.CRON_SCHEDULE

    def test_schedule_uses_env_default_status(self) -> None:
        """Schedule default_status respects the environment gate."""
        mg_schedule = definitions.all_schedules[0]
        assert mg_schedule.default_status == env_id.default_schedule_status

    def test_schedule_timezone(self) -> None:
        """Schedule runs in the configured timezone."""
        mg_schedule = definitions.all_schedules[0]
        assert mg_schedule.execution_timezone == _constants.CRON_TIMEZONE
