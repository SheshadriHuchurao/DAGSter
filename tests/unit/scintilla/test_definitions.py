"""Unit tests for sharkninja.scintilla.definitions: jobs and schedules."""

import dagster
from sharkninja.common import env_id
from sharkninja.scintilla import _constants, definitions
from sharkninja.scintilla.assets import tables

_TABLE = _constants.SharedTable("table", "SALES")
_WEEKLY = _constants.SharedTable(
    "weekly", "WEEKLY", replace_by="wm_yr_wk_nbr", recent_values=4
)
_CA_TABLE = _constants.SharedTable("table", "SALES", feed=_constants.CA_FEED)
_MX_TABLE = _constants.SharedTable("table", "SALES", feed=_constants.MX_FEED)
_CA_WEEKLY = _constants.SharedTable(
    "weekly",
    "WEEKLY",
    replace_by="wm_yr_wk_nbr",
    recent_values=4,
    feed=_constants.CA_FEED,
)


class TestDailyJob:
    """The daily job and schedule."""

    def test_one_job_covers_every_asset(self) -> None:
        """Every asset is in the domain-prefixed ingest job."""
        assets = tables.build_assets(_TABLE)
        defs = definitions.build_definitions(assets)
        jobs = list(defs.jobs or [])
        assert len(jobs) == 1
        assert jobs[0].name == "scintilla_ingest"
        assert dict(jobs[0].tags or {})["domain"] == "scintilla"
        assert list(defs.assets or []) == assets

    def test_schedule_is_daily_with_the_house_default_status(self) -> None:
        """DEV stays stopped. Deployments run."""
        assets = tables.build_assets(_TABLE)
        schedule = _schedule(definitions.build_definitions(assets))
        assert schedule.name == "scintilla_ingest_schedule"
        assert schedule.cron_schedule == "30 6 * * *"
        assert schedule.execution_timezone == "America/Los_Angeles"
        assert schedule.default_status == env_id.default_schedule_status


class TestMonthlyFullReload:
    """The monthly full reload of a table that loads only recent values."""

    @staticmethod
    def _defs() -> dagster.Definitions:
        """Definitions for one plain table and one limited table."""
        assets = tables.build_assets(_TABLE) + tables.build_assets(_WEEKLY)
        return definitions.build_definitions(assets, (_TABLE, _WEEKLY))

    def test_limited_table_gets_its_own_job(self) -> None:
        """The daily job covers every asset. The reload job is extra."""
        names = sorted(job.name for job in self._defs().jobs or [])
        assert names == ["scintilla_ingest", "scintilla_weekly_full_reload"]

    def test_reload_runs_monthly_with_a_valid_full_reload_config(
        self,
    ) -> None:
        """Monthly, after the daily run. Dagster accepts the config."""
        schedules = {s.name: s for s in self._defs().schedules or []}
        reload = schedules["scintilla_weekly_full_reload_schedule"]
        assert isinstance(reload, dagster.ScheduleDefinition)
        assert reload.cron_schedule == "30 9 1 * *"
        assert reload.execution_timezone == "America/Los_Angeles"
        assert reload.default_status == env_id.default_schedule_status
        tick = reload.evaluate_tick(dagster.build_schedule_context())
        assert tick.run_requests
        run_config = tick.run_requests[0].run_config
        op = "scintilla_weekly_files_s3"
        assert run_config == {"ops": {op: {"config": {"full_reload": True}}}}
        defs = dagster.Definitions.merge(
            self._defs(),
            dagster.Definitions(
                resources={
                    "snowflake": dagster.ResourceDefinition.none_resource(),
                    "new_s3_resource": dagster.ResourceDefinition.none_resource(),
                }
            ),
        )
        job = defs.resolve_job_def("scintilla_weekly_full_reload")
        result = dagster.validate_run_config(job, run_config)
        assert result["ops"][op]["config"]["full_reload"]

    def test_configured_upc_sales_has_a_monthly_reload(self) -> None:
        """The real configuration has every table and an upc_sales reload.

        The US names are the same as before the country feeds existed.
        """
        assert len(definitions.all_assets) == 2 * len(
            _constants.ALL_SHARED_TABLES
        )
        names = {s.name for s in definitions.defs.schedules or []}
        assert names == {
            "scintilla_ingest_schedule",
            "scintilla_upc_sales_full_reload_schedule",
            "scintilla_ca_ingest_schedule",
            "scintilla_ca_upc_sales_full_reload_schedule",
            "scintilla_mx_ingest_schedule",
            "scintilla_mx_upc_sales_full_reload_schedule",
        }


class TestFeeds:
    """Each feed has its own daily job, over its own assets only."""

    def test_each_feed_gets_its_own_job_and_schedule(self) -> None:
        """A failure in one country does not stop another country's job."""
        us_assets = tables.build_assets(_TABLE)
        ca_assets = tables.build_assets(_CA_TABLE)
        mx_assets = tables.build_assets(_MX_TABLE)
        defs = definitions.build_definitions(
            us_assets + ca_assets + mx_assets, (_TABLE, _CA_TABLE, _MX_TABLE)
        )
        jobs = {job.name: job for job in defs.jobs or []}
        assert set(jobs) == {
            "scintilla_ingest",
            "scintilla_ca_ingest",
            "scintilla_mx_ingest",
        }
        assert dict(jobs["scintilla_ca_ingest"].tags or {})["domain"] == (
            "scintilla"
        )
        resolved = dagster.Definitions.merge(
            defs,
            dagster.Definitions(
                resources={
                    "snowflake": dagster.ResourceDefinition.none_resource(),
                    "new_s3_resource": dagster.ResourceDefinition.none_resource(),
                }
            ),
        )
        assert _keys(resolved, "scintilla_ingest") == {
            "scintilla_sales_files_s3",
            "scintilla_sales_snowflake",
        }
        assert _keys(resolved, "scintilla_ca_ingest") == {
            "scintilla_ca_sales_files_s3",
            "scintilla_ca_sales_snowflake",
        }
        assert _keys(resolved, "scintilla_mx_ingest") == {
            "scintilla_mx_sales_files_s3",
            "scintilla_mx_sales_snowflake",
        }
        schedules = {s.name for s in defs.schedules or []}
        assert schedules == {
            "scintilla_ingest_schedule",
            "scintilla_ca_ingest_schedule",
            "scintilla_mx_ingest_schedule",
        }

    def test_ca_reload_has_a_ca_name_and_config(self) -> None:
        """The CA reload job and its op names do not clash with the US."""
        assets = tables.build_assets(_WEEKLY) + tables.build_assets(_CA_WEEKLY)
        defs = definitions.build_definitions(assets, (_WEEKLY, _CA_WEEKLY))
        schedules = {s.name: s for s in defs.schedules or []}
        reload = schedules["scintilla_ca_weekly_full_reload_schedule"]
        assert isinstance(reload, dagster.ScheduleDefinition)
        tick = reload.evaluate_tick(dagster.build_schedule_context())
        assert tick.run_requests
        assert tick.run_requests[0].run_config == {
            "ops": {
                "scintilla_ca_weekly_files_s3": {
                    "config": {"full_reload": True}
                }
            }
        }

    def test_configured_asset_names_are_unique(self) -> None:
        """No two configured tables share an asset name."""
        keys = [
            key.to_user_string()
            for asset in definitions.all_assets
            for key in asset.keys
        ]
        assert len(keys) == len(set(keys))


def _keys(defs: dagster.Definitions, job_name: str) -> set[str]:
    """The asset keys the job selects."""
    job = defs.resolve_job_def(job_name)
    return {
        key.to_user_string() for key in job.asset_layer.selected_asset_keys
    }


def _schedule(defs: dagster.Definitions) -> dagster.ScheduleDefinition:
    """The one schedule in ``defs``."""
    schedules = list(defs.schedules or [])
    assert len(schedules) == 1
    schedule = schedules[0]
    assert isinstance(schedule, dagster.ScheduleDefinition)
    return schedule
