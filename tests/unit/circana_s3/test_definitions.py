"""Unit tests for Circana S3 Dagster definitions."""

import dagster
from sharkninja.circana_s3 import _constants, definitions
from sharkninja.common import env_id


class TestCircanaS3Definitions:
    """Tests for the Circana S3 Dagster definitions wiring."""

    def test_defs_object_exists(self) -> None:
        """The module exposes a valid Definitions object."""
        assert isinstance(definitions.defs, dagster.Definitions)

    def test_has_four_assets(self) -> None:
        """One asset per landing table is loaded."""
        circana_keys = {
            key.path[-1]
            for asset in definitions.all_assets
            for key in asset.keys
        }
        assert circana_keys == {
            "circana_brand",
            "circana_item",
            "circana_cookware_cutlery_brand",
            "circana_cookware_cutlery_item",
        }

    def test_assets_in_group(self) -> None:
        """Every asset belongs to the Circana group."""
        circana_groups = {
            group
            for asset in definitions.all_assets
            for group in asset.group_names_by_key.values()
        }
        assert circana_groups == {_constants.GROUP_NAME}

    def test_job_covers_every_asset(self) -> None:
        """A single domain-prefixed job selects all four assets."""
        assert len(definitions.all_jobs) == 1
        circana_job = definitions.all_jobs[0]
        assert circana_job.name.startswith(str(_constants.DOMAIN))
        assert circana_job.selection.resolve(definitions.all_assets) == {
            key for asset in definitions.all_assets for key in asset.keys
        }

    def test_schedule(self) -> None:
        """The schedule uses the configured cron, timezone and env gate."""
        assert len(definitions.all_schedules) == 1
        circana_schedule = definitions.all_schedules[0]
        assert circana_schedule.cron_schedule == _constants.CRON_SCHEDULE
        assert circana_schedule.execution_timezone == _constants.CRON_TIMEZONE
        assert (
            circana_schedule.default_status == env_id.default_schedule_status
        )
