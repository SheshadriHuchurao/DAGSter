"""Dagster assets for the Bazaarvoice reviews pipeline.

Every region has the same shape, so a factory builds one asset per region.
"""

import datetime
import pathlib
import shutil
import types
from typing import Any, Literal, cast

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.common import division, utils

from .. import _api, _constants, _reconcile, _snowflake, partitions

# incremental: changed reviews only. check: also pages whose review count
# differs from the API. full: also every page.
Mode = Literal["incremental", "check", "full"]
_Phase = Literal["incremental", "reconcile"]
_INCREMENTAL: _Phase = "incremental"
_RECONCILE: _Phase = "reconcile"


def _partition_span(context: dagster.AssetExecutionContext) -> str:
    """Names the run's partition range, for S3 keys and scratch directories.

    A backfill under ``BackfillPolicy.single_run`` covers many partitions at
    once, where ``context.partition_key`` raises; the range names the whole
    span instead.
    """
    key_range = context.partition_key_range
    if key_range.start == key_range.end:
        return key_range.start
    return f"{key_range.start}_{key_range.end}"


class ReviewsConfig(dagster.Config):
    """Run options. With no config, a run loads the reviews changed in its
    window and checks no page."""

    mode: Mode = "incremental"
    # The most rows that the run may flag as removed. None means a share of
    # the region's rows. Zero flags no row and fails the run with the count.
    max_flagged_rows: int | None = None


def validate_config(config: ReviewsConfig) -> None:
    """Fails before any work when the config has no meaning."""
    if config.max_flagged_rows is not None and config.max_flagged_rows < 0:
        raise dagster.Failure(
            description=(
                "max_flagged_rows must be 0 or more, not "
                f"{config.max_flagged_rows}."
            ),
            # A retry has the same config and fails the same way.
            allow_retries=False,
        )


def flag_cap(config: ReviewsConfig, page_counts: dict[str, int]) -> int:
    """The most rows that the run may flag as removed."""
    if config.max_flagged_rows is not None:
        return config.max_flagged_rows
    return _reconcile.default_flag_cap(page_counts)


def build_region_asset(region: _constants.Region) -> dagster.AssetsDefinition:
    """Builds the asset that loads one region's reviews into Snowflake."""

    @dagster.asset(
        name=region.asset_name,
        group_name=_constants.GROUP_NAME,
        partitions_def=partitions.daily_partitions_def,
        backfill_policy=dagster.BackfillPolicy.single_run(),
        compute_kind=common_constants.SNOWFLAKE,
    )
    def reviews(
        context: dagster.AssetExecutionContext,
        config: ReviewsConfig,
        new_s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.MaterializeResult:
        """Bazaarvoice reviews of the region's product pages, with each row
        that a page no longer shows flagged as removed."""
        validate_config(config)
        run = _RegionRun(region, context, new_s3_resource, snowflake)
        try:
            return dagster.MaterializeResult(metadata=run.materialize(config))
        finally:
            run.remove_local_files()

    return reviews


# Module-level so utils.AssetLoader can discover the factory-built assets.
all_assets: list[dagster.AssetsDefinition] = [
    build_region_asset(region) for region in _constants.REGIONS
]


class _RegionRun:
    """One run of one region's asset. Its files and S3 keys sit under the
    run id, so two runs of one day never touch each other's files."""

    def __init__(
        self,
        region: _constants.Region,
        context: dagster.AssetExecutionContext,
        s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> None:
        self._region = region
        self._context = context
        self._s3_resource = s3_resource
        self._snowflake = snowflake
        self._run_id = context.run.run_id
        self._run_path = f"{_partition_span(context)}/{self._run_id}"
        # The database name is known once a connection is open.
        self._destination = region.table

    def materialize(self, config: ReviewsConfig) -> dict[str, Any]:
        """The run's metadata, after it loads the changed reviews and then
        checks the pages that the mode selects."""
        passkey = cast(
            str, dagster.EnvVar(self._region.api_key_env_var).get_value()
        )
        time_window = self._context.partition_time_window
        modified_from, modified_to = _api.epoch_window(
            time_window.start, time_window.end
        )
        self._context.log.info(
            "Reading Bazaarvoice %s reviews changed in [%d, %d) for %s",
            self._region.code,
            modified_from,
            modified_to,
            self._run_path,
        )
        incremental = _api.fetch_reviews_modified_between(
            passkey=passkey,
            modified_from=modified_from,
            modified_to=modified_to,
            output_dir=self._local_dir(_INCREMENTAL),
            logger=self._context.log,
        )
        metadata: dict[str, Any] = {
            "mode": config.mode,
            "partition_span": _partition_span(self._context),
            "catalog_products": len(incremental.scan.review_totals),
            "changed_products": len(incremental.scan.changed),
        }
        with self._snowflake.get_connection() as connection:
            self._destination = f"{connection.database}.{self._region.table}"
            metadata["destination"] = self._destination
            self._context.log.info(
                "Writing Bazaarvoice reviews to %s", self._destination
            )
            client = _snowflake.Client(self._context.log, connection)
            client.create_tables(self._region)
            client.create_stage_from_env_vars(
                self._region.s3_prefix, self._region.stage
            )
            try:
                metadata.update(
                    self._load(client, _INCREMENTAL, incremental.written.rows)
                )
            finally:
                client.clear_landing_table(self._region, self._run_id)
        if config.mode != "incremental":
            metadata.update(
                self._check_pages(passkey, incremental.scan, config)
            )
        return metadata

    def remove_local_files(self) -> None:
        """Deletes the run's downloaded review files."""
        shutil.rmtree(
            pathlib.Path(self._region.local_dir) / self._run_path,
            ignore_errors=True,
        )

    def _check_pages(
        self, passkey: str, scan: _api.CatalogScan, config: ReviewsConfig
    ) -> dict[str, Any]:
        """Pulls the selected pages in full and flags the rows that they no
        longer show."""
        with self._snowflake.get_connection() as connection:
            client = _snowflake.Client(self._context.log, connection)
            page_counts = client.select_page_review_counts(self._region)
            # Rows loaded after this instant came from another run, so this
            # run's pull cannot judge them.
            checked_before = client.select_current_time()
        selection = _reconcile.select_products_to_reconcile(
            scan, page_counts, config.mode == "full"
        )
        self._warn_about_scan(scan, selection)
        cap = flag_cap(config, page_counts)
        metadata: dict[str, Any] = {
            "mismatched_products": selection.mismatched,
            "pulled_products": len(selection.to_pull),
            "absent_products": len(selection.absent),
            "flag_cap": cap,
        }
        if not selection.to_pull and not selection.absent:
            self._context.log.info(
                "Every page in %s matches the API", self._destination
            )
            return metadata | {"verified_products": 0, "rows_flagged": 0}
        written = _api.fetch_complete_reviews(
            passkey,
            selection.to_pull,
            selection.absent,
            self._local_dir(_RECONCILE),
            self._context.log,
        )
        metadata["verified_products"] = written.products
        metadata["skipped_products"] = (
            len(selection.to_pull) - written.products
        )
        with self._snowflake.get_connection() as connection:
            client = _snowflake.Client(self._context.log, connection)
            try:
                metadata.update(self._load(client, _RECONCILE, written.rows))
                metadata["rows_flagged"] = self._flag(
                    client, checked_before, cap, passkey
                )
            finally:
                client.clear_landing_table(self._region, self._run_id)
        self._fail_when_most_pages_skipped(metadata)
        return metadata

    def _fail_when_most_pages_skipped(self, metadata: dict[str, Any]) -> None:
        """Fails the run when it skipped most of the pages that it pulled. The
        other pages stay loaded and flagged. The failure raises an alert.
        """
        skipped, pulled = (
            metadata["skipped_products"],
            metadata["pulled_products"],
        )
        if (
            skipped >= _constants.MIN_SKIPPED_PAGES
            and skipped > pulled * _constants.MAX_SKIPPED_FRACTION
        ):
            raise dagster.Failure(
                description=(
                    f"Skipped {skipped} of {pulled} pages in "
                    f"{self._destination}: their review lists were incomplete "
                    "or changed during the pull. Check the API."
                ),
                metadata=metadata,
            )

    def _warn_about_scan(
        self, scan: _api.CatalogScan, selection: _reconcile.Selection
    ) -> None:
        """Logs the catalog states that make the run check fewer pages."""
        if not scan.is_stable:
            self._context.log.warning(
                "The catalog moved during the scan, so this run flags no "
                "product that left the catalog"
            )
        if selection.ambiguous:
            self._context.log.warning(
                "Skipped %d catalog ids that differ only in case: %s",
                len(selection.ambiguous),
                selection.ambiguous,
            )

    def _load(
        self, client: _snowflake.Client, phase: _Phase, rows_written: int
    ) -> dict[str, int]:
        """The row counts of one phase. The run uploads the phase files, copies
        them to the landing table and merges them into the target table."""
        s3_prefix = f"{self._region.s3_prefix}/{self._run_path}/{phase}"
        try:
            self._upload(phase, s3_prefix)
            rows_loaded = client.copy_into_landing_table(
                self._region, f"{self._run_path}/{phase}", self._run_id
            )
            self._check_rows_loaded(
                phase, s3_prefix, rows_loaded, rows_written
            )
            inserted, updated = client.merge_into_table(
                self._region, self._run_id
            )
        finally:
            self._delete_s3_prefix(s3_prefix)
        self._context.log.info(
            "Merged %s rows into %s: %d inserted, %d updated",
            phase,
            self._destination,
            inserted,
            updated,
        )
        return {
            f"{phase}_rows_loaded": rows_loaded,
            f"{phase}_rows_inserted": inserted,
            f"{phase}_rows_updated": updated,
        }

    def _check_rows_loaded(
        self,
        phase: _Phase,
        s3_prefix: str,
        rows_loaded: int,
        rows_written: int,
    ) -> None:
        """Fails the run when the COPY loaded a different number of rows than
        the run wrote. A lost file would hide reviews from the check."""
        self._context.log.info(
            "COPY loaded %d of %d %s rows from %s into %s",
            rows_loaded,
            rows_written,
            phase,
            s3_prefix,
            self._region.landing_table,
        )
        if rows_loaded != rows_written:
            raise RuntimeError(
                f"COPY loaded {rows_loaded} of the {rows_written} {phase} "
                f"rows written under {s3_prefix}"
            )
        if not rows_written:
            self._context.log.warning(
                "No %s rows to load into %s: the API returned none for %s",
                phase,
                self._destination,
                self._run_path,
            )

    def _flag(
        self,
        client: _snowflake.Client,
        checked_before: datetime.datetime,
        cap: int,
        passkey: str,
    ) -> int:
        """The rows that this run flags as removed. When the count of rows to
        flag is above the cap, the run fails and flags no row."""
        to_flag = client.stage_removed_reviews(
            self._region, self._run_id, checked_before
        )
        if to_flag > cap:
            raise dagster.Failure(
                description=(
                    f"{to_flag} rows in {self._destination} would be flagged "
                    f"as removed, above the cap of {cap}. No row was flagged. "
                    "Check the API, then rerun with a larger max_flagged_rows."
                ),
                metadata={"rows_to_flag": to_flag, "flag_cap": cap},
                # A retry pulls the same pages and fails the same way.
                allow_retries=False,
            )
        if to_flag:
            self._keep_rows_still_shown(client, passkey)
        flagged = client.flag_removed_reviews(self._region)
        self._context.log.info(
            "Flagged %d rows in %s as removed from their page",
            flagged,
            self._destination,
        )
        return flagged

    def _keep_rows_still_shown(
        self, client: _snowflake.Client, passkey: str
    ) -> None:
        """Removes each row that the API still shows on its page from the list.
        A page that changes between two requests of a pull can hide a row."""
        staged = client.select_staged_removals(self._region)
        shown = _api.find_reviews_on_pages(passkey, staged, self._context.log)
        if shown:
            removed = client.unstage_removals(self._region, shown)
            if removed != len(shown):
                # A row that stays on the list would flag a live review.
                raise RuntimeError(
                    f"Removed {removed} of the {len(shown)} rows that the API "
                    f"still shows from the list for {self._destination}"
                )
        self._context.log.info(
            "The API still shows %d of the %d rows to flag in %s. The run "
            "keeps them.",
            len(shown),
            len(staged),
            self._destination,
        )

    def _upload(self, phase: _Phase, s3_prefix: str) -> None:
        """Uploads one phase's review files to S3."""
        for file in sorted(self._local_dir(phase).glob("*.json")):
            file_def = types.SimpleNamespace(path=f"{s3_prefix}/{file.name}")
            utils.upload_file_to_s3(
                self._s3_resource,
                cast(division.FileDef, file_def),
                file,
                bucket=common_constants.NEW_AWS_BUCKET,
            )
        self._context.log.info(
            "Uploaded %s review files to %s", phase, s3_prefix
        )

    def _delete_s3_prefix(self, s3_prefix: str) -> None:
        """Deletes one phase's files, so S3 keeps no copy of them."""
        s3_client = self._s3_resource.get_client()
        paginator = s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(
            Bucket=common_constants.NEW_AWS_BUCKET, Prefix=f"{s3_prefix}/"
        ):
            for obj in page.get("Contents", []):
                s3_client.delete_object(
                    Bucket=common_constants.NEW_AWS_BUCKET, Key=obj["Key"]
                )

    def _local_dir(self, phase: _Phase) -> pathlib.Path:
        """Scratch directory for one phase's review files."""
        return pathlib.Path(self._region.local_dir) / self._run_path / phase
