"""Unit tests for the Bazaarvoice module's constants and Dagster definitions."""

import pathlib
from unittest.mock import patch

import dagster
from sharkninja.bazaarvoice import (
    _constants,
    _snowflake,
    definitions,
    partitions,
)
from sharkninja.common import env_id


class TestRegionNaming:
    """Tests for the per-region naming derived from the region code."""

    def test_all_four_regions_present(self) -> None:
        """The module covers exactly the four Bazaarvoice displays."""
        codes = [region.code for region in _constants.REGIONS]

        assert codes == ["EU", "US", "CA", "MX"]

    def test_each_region_lands_in_its_own_table(self) -> None:
        """Region tables are distinct and schema-qualified."""
        tables = {region.table for region in _constants.REGIONS}

        assert tables == {
            "BAZAARVOICE_REVIEWS.REVIEWS_EU",
            "BAZAARVOICE_REVIEWS.REVIEWS_US",
            "BAZAARVOICE_REVIEWS.REVIEWS_CA",
            "BAZAARVOICE_REVIEWS.REVIEWS_MX",
        }

    def test_landing_table_is_separate_from_target(self) -> None:
        """The landing table never collides with the merge target."""
        for region in _constants.REGIONS:
            assert region.landing_table != region.table

    def test_api_key_env_var_names(self) -> None:
        """Each region reads its passkey from its own env var."""
        env_vars = [region.api_key_env_var for region in _constants.REGIONS]

        assert env_vars == [
            "BAZAARVOICE_API_KEY_EU",
            "BAZAARVOICE_API_KEY_US",
            "BAZAARVOICE_API_KEY_CA",
            "BAZAARVOICE_API_KEY_MX",
        ]

    def test_s3_prefixes_are_unique(self) -> None:
        """Regions never share an S3 prefix, so uploads cannot cross-load."""
        prefixes = {region.s3_prefix for region in _constants.REGIONS}

        assert len(prefixes) == len(_constants.REGIONS)

    def test_s3_prefix_is_environment_scoped(self) -> None:
        """Prefixes carry the env scope so a dev run cannot clear prod objects."""
        scope = env_id.path.as_posix().strip("/")

        for region in _constants.REGIONS:
            assert region.s3_prefix.startswith(f"{scope}/")
            assert region.s3_prefix.endswith(
                f"bazaarvoice/reviews_{region.slug}"
            )


class TestS3PrefixOnWindows:
    """Tests for the S3 prefix when a developer runs on Windows."""

    def test_the_prefix_uses_forward_slashes(self) -> None:
        """Snowflake drops a backslash from the stage URL, so files go
        missing."""
        windows_path = pathlib.PureWindowsPath("dev", "someone")
        with patch.object(_constants.env_id, "path", windows_path):
            prefix = _constants.REGIONS[0].s3_prefix

        assert prefix == "dev/someone/bazaarvoice/reviews_eu"


class TestPagingLimits:
    """Tests for the documented API ceilings."""

    def test_page_size_within_api_limit(self) -> None:
        """The API rejects a Limit above 100."""
        assert _constants.PAGE_SIZE <= 100

    def test_max_offset_within_api_limit(self) -> None:
        """The API rejects an Offset above 300000."""
        assert _constants.MAX_OFFSET <= 300000


class TestDefinitions:
    """Tests for the assembled Dagster definitions."""

    def test_builds_one_asset_per_region(self) -> None:
        """Each region loads in one step. A run costs two credits."""
        keys = [asset.key.to_user_string() for asset in definitions.all_assets]

        assert keys == [region.asset_name for region in _constants.REGIONS]

    def test_the_asset_keeps_the_old_load_key(self) -> None:
        """The old key keeps the partition history of every region."""
        assert _constants.REGIONS[0].asset_name == (
            "bazaarvoice_load_reviews_eu_to_snowflake"
        )

    def test_each_job_selects_its_region_asset(self) -> None:
        """A job runs only the asset of its own region."""
        for job, region in zip(definitions.all_jobs, _constants.REGIONS):
            selected = job.selection.resolve(definitions.all_assets)
            assert {key.to_user_string() for key in selected} == {
                region.asset_name
            }

    def test_one_job_and_schedule_per_region(self) -> None:
        """Each region gets its own job and its own schedule."""
        assert len(definitions.all_jobs) == len(_constants.REGIONS)
        assert len(definitions.all_schedules) == len(_constants.REGIONS)

    def test_job_names_are_domain_prefixed(self) -> None:
        """Jobs carry the standard domain prefix from the common helper."""
        names = {job.name for job in definitions.all_jobs}

        assert names == {
            "bazaarvoice_reviews_eu",
            "bazaarvoice_reviews_us",
            "bazaarvoice_reviews_ca",
            "bazaarvoice_reviews_mx",
        }

    def test_schedule_names_are_unchanged(self) -> None:
        """Dagster+ keeps the state of a schedule by its name."""
        names = [schedule.name for schedule in definitions.all_schedules]

        assert names == [
            f"bazaarvoice_reviews_{region.slug}_schedule"
            for region in _constants.REGIONS
        ]

    def test_six_pulls_a_day_staggered_by_region(self) -> None:
        """Regions do not all hit the API at the same minute."""
        crons = [
            list(schedule.cron_schedule)
            for schedule in definitions.all_schedules
        ]

        assert crons[0] == [
            "20 0 * * *",
            "0 5 * * *",
            "20 11 * * *",
            "20 14 * * *",
            "20 17 * * *",
            "20 20 * * *",
        ]
        assert crons[3] == [
            "45 0 * * *",
            "30 5 * * *",
            "45 11 * * *",
            "45 14 * * *",
            "45 17 * * *",
            "45 20 * * *",
        ]

    def test_schedules_follow_the_environment(self) -> None:
        """Schedules stay stopped in DEV and run in STG and PROD."""
        for schedule in definitions.all_schedules:
            assert schedule.default_status == env_id.default_schedule_status
            assert schedule.execution_timezone == "UTC"


class TestRunScopedLoad:
    """Tests that the landing table is scoped to the run that copied it.

    Two partitions of one region can run concurrently (a backfill, or a manual
    run overlapping the schedule). Without run scoping, one run's truncate or
    merge would consume the other's uncommitted batch.
    """

    def _client(self) -> _snowflake.Client:
        return _snowflake.Client.__new__(_snowflake.Client)

    def test_copy_stamps_the_run_id(self) -> None:
        """The COPY writes the run id onto every landing row."""
        with patch.object(
            _snowflake.Client, "execute_domain_script"
        ) as mock_execute, patch.object(
            _snowflake.Client, "_get_aws_credentials", return_value=("k", "s")
        ):
            self._client().copy_into_landing_table(
                _constants.REGIONS[0], "2026-09-08", "run-abc"
            )

        assert mock_execute.call_args[0][1]["run_id"] == "run-abc"

    def test_merge_only_reads_this_run(self) -> None:
        """The MERGE source is filtered to the run's own rows."""
        with patch.object(
            _snowflake.Client, "execute_domain_script"
        ) as mock_execute:
            self._client().merge_into_table(_constants.REGIONS[0], "run-abc")

        assert mock_execute.call_args[0][1]["run_id"] == "run-abc"

    def test_clear_only_deletes_this_run(self) -> None:
        """Cleanup deletes by run id rather than truncating the table."""
        with patch.object(
            _snowflake.Client, "execute_domain_script"
        ) as mock_execute:
            self._client().clear_landing_table(
                _constants.REGIONS[0], "run-abc"
            )

        mapping = mock_execute.call_args[0][1]
        assert mapping["run_id"] == "run-abc"
        assert mapping["retention_days"] == str(
            _constants.LANDING_RETENTION_DAYS
        )

    def test_run_id_is_escaped(self) -> None:
        """A quote in the run id cannot break out of the SQL literal."""
        with patch.object(
            _snowflake.Client, "execute_domain_script"
        ) as mock_execute:
            self._client().merge_into_table(_constants.REGIONS[0], "a'b")

        assert mock_execute.call_args[0][1]["run_id"] == "a''b"


class TestMergeGuards:
    """Tests on the merge SQL that protect against out-of-order reruns."""

    def _merge_sql(self) -> str:
        return (
            pathlib.Path(_snowflake.__file__).parent
            / "sql"
            / "merge_into_table.sql"
        ).read_text(encoding="utf-8")

    def test_update_is_guarded_by_last_modification_time(self) -> None:
        """An older partition cannot overwrite a newer review payload."""
        sql = self._merge_sql()

        assert "WHEN MATCHED AND" in sql
        assert (
            "source.last_modification_time > target.last_modification_time"
            in sql
        )

    def test_landing_rows_are_filtered_by_run(self) -> None:
        """The merge never reads another run's landing rows."""
        assert "_run_id = '{run_id}'" in self._merge_sql()

    def test_grain_is_review_per_product(self) -> None:
        """A syndicated review is kept once per product, not once overall.

        Matching on review_id alone collapsed every syndicated copy into a
        single row, so a product whose reviews were all syndicated from
        elsewhere loaded nothing at all.
        """
        sql = self._merge_sql()

        assert "PARTITION BY review_id, product_id, reference_sku" in sql
        assert (
            "        target.review_id = source.review_id\n"
            "        AND target.product_id = source.product_id\n"
            "        AND target.reference_sku = source.reference_sku" in sql
        )

    def test_grain_separates_the_products_a_review_was_fetched_for(
        self,
    ) -> None:
        """A review reached through several products is a row for each.

        The API answers a product's query with the syndicated and family
        reviews rolled into it, so the id a review names is not the id it was
        fetched for, and only the latter reproduces a product page.
        """
        sql = self._merge_sql()

        assert "review:_ReferenceProductId::VARCHAR AS reference_sku" in sql
        assert "AND target.reference_sku = source.reference_sku" in sql

    def test_null_product_id_is_filtered_out(self) -> None:
        """A null product_id never matches and would duplicate every run."""
        assert "review:ProductId::VARCHAR IS NOT NULL" in self._merge_sql()

    def test_null_reference_sku_is_filtered_out(self) -> None:
        """A null reference_sku never matches and would duplicate every run."""
        assert (
            "review:_ReferenceProductId::VARCHAR IS NOT NULL"
            in self._merge_sql()
        )

    def test_product_id_is_part_of_the_key_not_an_update(self) -> None:
        """product_id must not be reassigned; it identifies the row."""
        assert (
            "target.product_id = source.product_id," not in self._merge_sql()
        )

    def test_reference_sku_is_part_of_the_key_not_an_update(self) -> None:
        """reference_sku must not be reassigned; it identifies the row."""
        assert (
            "target.reference_sku = source.reference_sku,"
            not in self._merge_sql()
        )


class TestBackfillPolicy:
    """Tests that history loads through the same assets as the daily run.

    Under BackfillPolicy.single_run a backfill across a range materializes as
    one run spanning the whole window, so years of history cost one catalog
    scan rather than one per day. Without it, the range would need ~2,800
    separate runs.
    """

    def test_every_asset_backfills_in_a_single_run(self) -> None:
        """Every asset carries the policy, so a backfill runs as one run."""
        for asset in definitions.all_assets:
            assert asset.backfill_policy == dagster.BackfillPolicy.single_run()

    def test_partitions_cover_history(self) -> None:
        """Partitions reach back to 2019, the full retrievable history."""
        assert _constants.PARTITION_START_DATE == "2019-01-01"
        assert len(partitions.daily_partitions_def.get_partition_keys()) > 2500

    def test_one_job_per_region_only(self) -> None:
        """The same asset loads history and new reviews, so each region has one
        job."""
        assert len(definitions.all_jobs) == len(_constants.REGIONS)
        assert len(definitions.all_assets) == len(_constants.REGIONS)
