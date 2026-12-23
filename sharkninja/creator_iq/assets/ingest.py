"""Dagster assets for the CreatorIQ ingestion pipeline.

Each table has an asset that writes to S3 and an asset that loads Snowflake.
"""

import dataclasses
import datetime
import io
import json
import logging
import types
import zoneinfo
from typing import Any, cast

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.common import division, utils

from .. import _api, _constants, _snowflake


@dataclasses.dataclass(frozen=True)
class Upload:
    """What one run stored in S3 for a table, for the load asset to check."""

    folder: str
    record_count: int
    incomplete_campaign_ids: tuple[str, ...]


def build_table_assets(
    table: _constants.Table,
) -> list[dagster.AssetsDefinition]:
    """Builds the S3 upload asset and the Snowflake load asset of a table."""
    upload_name, load_name = table.asset_names
    instance = table.instance

    @dagster.asset(
        name=upload_name,
        group_name=str(instance.domain),
        compute_kind=common_constants.S3,
        description=f"CreatorIQ {table.name} records stored in S3 as JSON.",
    )
    def table_in_s3(
        context: dagster.AssetExecutionContext,
        new_s3_resource: s3.S3Resource,
    ) -> Upload:
        """CreatorIQ records of one table, stored in S3 as JSON."""
        api_key = cast(
            str, dagster.EnvVar(instance.api_key_env_var).get_value()
        )
        if not api_key:
            raise RuntimeError(f"{instance.api_key_env_var} is not set")
        run_date = datetime.datetime.now(
            zoneinfo.ZoneInfo(_constants.TIMEZONE)
        ).date()
        # Each run writes its own folder, so runs cannot mix their files.
        folder = f"{run_date.isoformat()}/{context.run_id}"
        writer = _S3JsonWriter(
            new_s3_resource,
            common_constants.NEW_AWS_BUCKET,
            f"{table.s3_prefix}/{folder}",
        )
        writer.clear()
        context.log.info(
            "Fetching CreatorIQ %s from %s", table.name, table.path
        )
        requests_before = _api.requests_sent()
        try:
            incomplete = _fetch_into(table, api_key, writer, context.log)
            writer.close()
        finally:
            # Shows this step's share of the key's 100,000 requests a day.
            # A failed step uses requests too, so this logs on failure.
            api_requests = _api.requests_sent() - requests_before
            context.log.info(
                "Sent %d CreatorIQ API requests for %s",
                api_requests,
                table.name,
            )
        if writer.record_count == 0:
            raise RuntimeError(
                f"CreatorIQ returned no {table.name} records. Nothing was "
                "loaded, so no rows are flagged as deleted."
            )
        context.log.info(
            "Uploaded %d %s records in %d files to s3://%s/%s",
            writer.record_count,
            table.name,
            writer.file_count,
            writer.bucket,
            writer.prefix,
        )
        if incomplete:
            context.log.warning(
                "%d campaigns came back incomplete for %s and are kept out "
                "of the deleted flagging: %s",
                len(incomplete),
                table.name,
                ", ".join(incomplete),
            )
        context.add_output_metadata(
            {
                "records": writer.record_count,
                "files": writer.file_count,
                "s3_prefix": writer.prefix,
                "incomplete_campaigns": len(incomplete),
                "api_requests": api_requests,
            }
        )
        return Upload(folder, writer.record_count, incomplete)

    @dagster.asset(
        name=load_name,
        group_name=str(instance.domain),
        compute_kind=common_constants.SNOWFLAKE,
        ins={"upload": dagster.AssetIn(key=upload_name)},
        description=f"CreatorIQ {table.name} merged into {table.table}.",
    )
    def load_to_snowflake(
        context: dagster.AssetExecutionContext,
        upload: Upload,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> None:
        """CreatorIQ records of one table, merged into Snowflake."""
        target = f"{_database()}.{table.table}"
        context.log.info(
            "Loading %s/%s into %s", table.s3_prefix, upload.folder, target
        )
        with snowflake.get_connection() as connection:
            client = _snowflake.Client(context.log, connection, instance)
            client.create_table(table)
            client.create_stage_from_env_vars(table.s3_prefix, table.stage)
            batch = client.copy_into_batch(table, upload.folder)
            # A different count means the S3 folder no longer holds this run.
            if batch.rows != upload.record_count:
                raise RuntimeError(
                    f"Copied {batch.rows} rows for {table.name}, expected "
                    f"{upload.record_count}"
                )
            # The merge drops a keyless record, so the flag step would then
            # mark its real row deleted. Stop before the merge instead.
            if batch.keyless:
                raise RuntimeError(
                    f"{batch.keyless} copied {table.name} records have no "
                    "key, so the load stops before the merge"
                )
            counts = client.merge_and_flag_deleted(
                table, list(upload.incomplete_campaign_ids)
            )
        _log_load(context, target, batch, counts)

    return [table_in_s3, load_to_snowflake]


class _S3JsonWriter:
    """Writes records to one S3 prefix as numbered JSON array files."""

    def __init__(
        self, s3_resource: s3.S3Resource, bucket: str, prefix: str
    ) -> None:
        self.bucket = bucket
        self.prefix = prefix
        self.record_count = 0
        self.file_count = 0
        self._s3_resource = s3_resource
        self._buffer: list[dict[str, Any]] = []

    def clear(self) -> None:
        """Deletes what an earlier try of this step left in the prefix."""
        s3_client = self._s3_resource.get_client()
        paginator = s3_client.get_paginator("list_objects_v2")
        # The trailing slash stops one table's prefix matching another's.
        for page in paginator.paginate(
            Bucket=self.bucket, Prefix=f"{self.prefix}/"
        ):
            for obj in page.get("Contents", []):
                s3_client.delete_object(Bucket=self.bucket, Key=obj["Key"])

    def add(self, records: list[dict[str, Any]]) -> None:
        """Buffers records and writes a file whenever the buffer is full."""
        self._buffer.extend(records)
        while len(self._buffer) >= _constants.RECORDS_PER_FILE:
            self._write(self._buffer[: _constants.RECORDS_PER_FILE])
            del self._buffer[: _constants.RECORDS_PER_FILE]

    def close(self) -> None:
        """Writes whatever is still buffered."""
        if self._buffer:
            self._write(self._buffer)
            self._buffer = []

    def _write(self, records: list[dict[str, Any]]) -> None:
        """Uploads one file of records."""
        key = f"{self.prefix}/part-{self.file_count:05d}.json"
        body = io.BytesIO(json.dumps(records, ensure_ascii=False).encode())
        file_def = cast(division.FileDef, types.SimpleNamespace(path=key))
        utils.upload_to_s3(self._s3_resource, file_def, body, self.bucket)
        self.file_count += 1
        self.record_count += len(records)


def _fetch_into(
    table: _constants.Table,
    api_key: str,
    writer: _S3JsonWriter,
    logger: logging.Logger,
) -> tuple[str, ...]:
    """Fetches a table into the writer and returns its incomplete campaigns."""
    retrieved_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
    if not table.per_campaign:
        writer.add(
            _stamp(_api.fetch_table(table, api_key, logger), retrieved_at)
        )
        return ()
    campaigns = _api.fetch_table(_constants.CAMPAIGNS, api_key, logger)
    ids = _api.distinct_campaign_ids(campaigns)
    logger.info("Fetching %s for %d campaigns", table.name, len(ids))
    incomplete: list[str] = []
    for result in _api.fetch_per_campaign(table, api_key, ids, logger):
        writer.add(_stamp(result.records, retrieved_at))
        if not result.complete:
            incomplete.append(result.campaign_id)
    return tuple(sorted(incomplete, key=int))


def _stamp(
    records: list[dict[str, Any]], retrieved_at: str
) -> list[dict[str, Any]]:
    """Adds the fetch time to each record."""
    for record in records:
        record[_constants.RETRIEVED_AT_KEY] = retrieved_at
    return records


def _database() -> str:
    """The Snowflake database the run writes to, for log lines."""
    return str(dagster.EnvVar("SNOWFLAKE_DATABASE").get_value())


def _log_load(
    context: dagster.AssetExecutionContext,
    target: str,
    batch: _snowflake.BatchCounts,
    counts: _snowflake.MergeCounts,
) -> None:
    """Logs and records what one load changed."""
    if batch.rows > batch.keys:
        context.log.warning(
            "Dropped %d duplicate or keyless records before merging into %s",
            batch.rows - batch.keys,
            target,
        )
    context.log.info(
        "Loaded %s: %d inserted, %d updated, %d flagged deleted",
        target,
        counts.inserted,
        counts.updated,
        counts.flagged_deleted,
    )
    if counts.inserted + counts.updated == 0:
        context.log.warning("No rows were inserted or updated in %s", target)
    context.add_output_metadata(
        {
            "copied_rows": batch.rows,
            "distinct_keys": batch.keys,
            "inserted": counts.inserted,
            "updated": counts.updated,
            "flagged_deleted": counts.flagged_deleted,
        }
    )


# Module-level so utils.AssetLoader can discover the factory-built assets.
all_assets: list[dagster.AssetsDefinition] = [
    asset for table in _constants.TABLES for asset in build_table_assets(table)
]
