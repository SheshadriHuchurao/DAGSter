"""Component for exporting Snowflake query results to Amazon S3.

This component runs one or more SQL queries against Snowflake and writes the
results to an S3 bucket. Two modes are supported:

* ``stream`` (default) — pandas streams the result set in chunks to a local
  temp file (csv / csv.gz / txt / xlsx) and uploads it via boto3 multipart.
  Memory usage is bounded by the chunk size; the 5 GB single-PUT limit does
  not apply. xlsx is buffered in memory because the format is not
  streamable.
* ``copy_into`` — Snowflake's server-side ``COPY INTO @stage`` writes
  directly to S3 in parallel from the warehouse, with no data flowing
  through the Dagster worker. Recommended for very large exports. Requires
  a pre-provisioned Snowflake external stage and supports csv / csv.gz only.

All reports in a single job run share a consistent timestamp so the S3
keys for one run can be correlated.

The component intentionally reuses the shared ``snowflake`` and
``new_s3_resource`` resources defined in ``sharkninja.common.definitions``;
it does not redefine connection logic for either system.
"""

import dataclasses
import logging
import os
import time
from typing import Any, Final, Optional

import dagster as dg
from sharkninja.common import constants, env_id, utils
from sharkninja.components import _export_utils

_DEFAULT_FILE_FORMAT: Final = "csv.gz"
_DEFAULT_S3_RESOURCE_KEY: Final = "new_s3_resource"
_DEFAULT_SNOWFLAKE_RESOURCE_KEY: Final = "snowflake"
_DEFAULT_TIMEZONE: Final = "America/New_York"
_DEFAULT_MODE: Final = "stream"
_SUPPORTED_MODES: Final = frozenset({"stream", "copy_into"})


class SnowflakeToS3ReportSpec(dg.Model):
    """Configuration for a single Snowflake-to-S3 export.

    Attributes:
        name: Human-readable report name. Used in logs and to derive the op
            name and the default file name.
        query: SQL query executed against Snowflake.
        s3_prefix: S3 key prefix under which the file is uploaded (the
            environment prefix is prepended automatically). For
            ``copy_into`` mode this is the path appended to the stage URL.
        file_format: Output format for this report. Overrides the job's
            default. One of ``csv``, ``csv.gz``, ``xlsx``, or ``txt``.
            ``copy_into`` mode supports only ``csv`` / ``csv.gz``.
        file_name_prefix: Optional override for the file name stem. When
            unset, the slugified report name is used.
        bucket: Optional override for the destination S3 bucket. Ignored in
            ``copy_into`` mode (the stage URL determines the bucket).
        mode: ``stream`` (default) or ``copy_into``. Overrides the job
            default.
        stage: Snowflake stage name (e.g.
            ``"@analytics.public.s3_exports"``) for ``copy_into`` mode.
            Required when ``mode == "copy_into"``.
        single_file: When ``mode == "copy_into"``, set ``True`` (default) for
            a single consolidated file or ``False`` for parallel multi-file
            unload (recommended above ~5 GB).
        chunk_size: Streaming row chunk size for ``stream`` mode. Defaults
            to the job-level value (50,000).
        purge_before_upload: When ``True``, every object under the env-scoped
            ``s3_prefix`` is deleted before the new file is uploaded so that
            the destination folder contains only the freshly exported file.
            Supported in ``stream`` mode only. Defaults to ``False``.
    """

    name: str
    query: str
    s3_prefix: str
    file_format: str | None = None
    file_name_prefix: str | None = None
    bucket: str | None = None
    mode: str | None = None
    stage: str | None = None
    single_file: bool | None = None
    chunk_size: int | None = None
    purge_before_upload: bool = False


class SnowflakeToS3ExportComponent(dg.Component, dg.Resolvable, dg.Model):
    """Exports the results of Snowflake queries to S3 on a schedule.

    YAML schema example::

        type: sharkninja.components.snowflake_to_s3_export_component.SnowflakeToS3ExportComponent
        attributes:
          name: my_export
          schedule: "0 6 * * *"
          timezone: America/New_York
          file_format: csv.gz
          mode: copy_into
          stage: "@analytics.public.s3_exports"
          bucket: env:DAGSTER_AWS_BUCKET
          reports:
            - name: My Report
              query: "SELECT * FROM analytics.my_view"
              s3_prefix: my_export/my_report
    """

    name: str
    reports: list[SnowflakeToS3ReportSpec]
    schedule: str
    timezone: str = _DEFAULT_TIMEZONE
    file_format: str = _DEFAULT_FILE_FORMAT
    bucket: str | None = None
    mode: str = _DEFAULT_MODE
    stage: str | None = None
    single_file: bool = True
    chunk_size: int = _export_utils.DEFAULT_CHUNK_SIZE
    s3_resource_key: str = _DEFAULT_S3_RESOURCE_KEY
    snowflake_resource_key: str = _DEFAULT_SNOWFLAKE_RESOURCE_KEY

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Builds the job and schedule for this Snowflake-to-S3 export."""
        config = S3ExportConfig(
            file_format=self.file_format,
            bucket=_resolve_bucket(self.bucket),
            mode=self.mode,
            stage=self.stage,
            single_file=self.single_file,
            chunk_size=self.chunk_size,
            resource_keys=ResourceKeys(
                s3=self.s3_resource_key,
                snowflake=self.snowflake_resource_key,
            ),
        )
        job = build_snowflake_to_s3_export_job(
            name=self.name,
            reports=list(self.reports),
            timezone=self.timezone,
            config=config,
        )
        schedule = dg.ScheduleDefinition(
            name=f"{self.name}_schedule",
            cron_schedule=self.schedule,
            job=job,
            execution_timezone=self.timezone,
            default_status=env_id.default_schedule_status,
        )
        return dg.Definitions(jobs=[job], schedules=[schedule])


@dataclasses.dataclass(frozen=True)
class ResourceKeys:
    """Resource keys used by the export job.

    Attributes:
        s3: Resource key for the ``S3Resource``.
        snowflake: Resource key for the ``SnowflakeResource``.
    """

    s3: str = _DEFAULT_S3_RESOURCE_KEY
    snowflake: str = _DEFAULT_SNOWFLAKE_RESOURCE_KEY


@dataclasses.dataclass(frozen=True)
class S3ExportConfig:
    """Job-level configuration shared by every report op in a job.

    Attributes:
        file_format: Default file format applied to reports without override.
        bucket: Default destination S3 bucket. ``None`` resolves to
            ``constants.NEW_AWS_BUCKET``.
        mode: Default export mode (``stream`` or ``copy_into``).
        stage: Default Snowflake stage for ``copy_into`` mode.
        single_file: Default single-file behavior for ``copy_into``.
        chunk_size: Default streaming chunk size for ``stream`` mode.
        resource_keys: Snowflake and S3 resource keys.
    """

    file_format: str = _DEFAULT_FILE_FORMAT
    bucket: Optional[str] = None
    mode: str = _DEFAULT_MODE
    stage: Optional[str] = None
    single_file: bool = True
    chunk_size: int = _export_utils.DEFAULT_CHUNK_SIZE
    resource_keys: ResourceKeys = dataclasses.field(
        default_factory=ResourceKeys
    )


def build_snowflake_to_s3_export_job(
    name: str,
    reports: list[SnowflakeToS3ReportSpec],
    timezone: str = _DEFAULT_TIMEZONE,
    config: Optional[S3ExportConfig] = None,
) -> dg.JobDefinition:
    """Builds a job that exports Snowflake query results to S3.

    Args:
        name: Base name for the job. The job is named ``{name}_job`` and
            tagged with ``domain={name}``.
        reports: List of report specifications to export.
        timezone: Timezone for the run timestamp (e.g., ``America/New_York``).
        config: Optional ``S3ExportConfig`` overriding format, mode, bucket,
            stage, and resource keys. Defaults to the standard ``stream``
            csv.gz export to ``NEW_AWS_BUCKET``.

    Returns:
        A ``JobDefinition`` running one timestamp op followed by all report
        ops in parallel.
    """
    if not reports:
        raise ValueError("At least one report is required.")
    _validate_unique_names(reports)
    resolved_config = _resolve_config(config)
    for report in reports:
        _validate_report(report, resolved_config)

    timestamp_op = _create_timestamp_op(name, timezone)
    report_ops = [
        _create_report_op(job_name=name, report=report, config=resolved_config)
        for report in reports
    ]
    return _export_utils.build_export_job(name, timestamp_op, report_ops)


def _resolve_config(config: Optional[S3ExportConfig]) -> S3ExportConfig:
    """Returns a fully populated config with defaults applied."""
    base = config or S3ExportConfig()
    _export_utils.normalize_file_format(base.file_format, base.file_format)
    if base.mode not in _SUPPORTED_MODES:
        raise ValueError(
            f"Unsupported mode: {base.mode!r}. "
            f"Supported modes: {sorted(_SUPPORTED_MODES)}."
        )
    return dataclasses.replace(
        base, bucket=base.bucket or constants.NEW_AWS_BUCKET
    )


def _validate_report(
    report: SnowflakeToS3ReportSpec, config: S3ExportConfig
) -> None:
    """Validates per-report mode/format/stage compatibility."""
    mode = report.mode or config.mode
    if mode not in _SUPPORTED_MODES:
        raise ValueError(f"Report {report.name!r}: unsupported mode {mode!r}.")
    file_format = _export_utils.normalize_file_format(
        report.file_format, config.file_format
    )
    if mode == "copy_into":
        if file_format not in _export_utils.COPY_INTO_FILE_FORMATS:
            raise ValueError(
                f"Report {report.name!r}: COPY INTO mode supports only "
                f"{sorted(_export_utils.COPY_INTO_FILE_FORMATS)}; "
                f"got {file_format!r}."
            )
        stage = report.stage or config.stage
        if not stage:
            raise ValueError(
                f"Report {report.name!r}: COPY INTO mode requires a "
                "Snowflake `stage` on the report or job config."
            )
        if report.purge_before_upload:
            raise ValueError(
                f"Report {report.name!r}: `purge_before_upload` is supported "
                "in `stream` mode only."
            )


def _resolve_bucket(bucket: str | None) -> str | None:
    """Resolved bucket value supporting ``env:NAME`` indirection.

    Returns ``None`` if ``bucket`` is ``None``, allowing the caller to fall
    back to the default bucket constant.
    """
    if bucket is None:
        return None
    resolved = _export_utils.resolve_env_indirection(bucket)
    if isinstance(resolved, dg.EnvVar):
        value = resolved.get_value()
        if not value:
            raise ValueError(
                f"Environment variable for bucket `{bucket}` is unset."
            )
        return value
    return resolved


def _validate_unique_names(reports: list[SnowflakeToS3ReportSpec]) -> None:
    """Ensures report names produce distinct op names within a job."""
    seen: set[str] = set()
    for report in reports:
        slug = _export_utils.slugify(report.name)
        if not slug:
            raise ValueError(
                f"Report name `{report.name}` slugifies to an empty string."
            )
        if slug in seen:
            raise ValueError(
                f"Duplicate report name (after slugification): `{slug}`."
            )
        seen.add(slug)


def _create_timestamp_op(name: str, timezone: str) -> dg.OpDefinition:
    """Creates an op that produces the run-wide timestamp string."""
    op_name = f"{name}_generate_timestamp"

    @dg.op(name=op_name)
    def generate_timestamp() -> str:
        """Run-wide timestamp shared by every report op."""
        return _export_utils.current_timestamp(timezone)

    return generate_timestamp


def _create_report_op(
    job_name: str,
    report: SnowflakeToS3ReportSpec,
    config: S3ExportConfig,
) -> dg.OpDefinition:
    """Creates an op that exports a single report to S3."""
    op_name = f"{job_name}_export_{_export_utils.slugify(report.name)}"
    assert config.bucket is not None  # Guaranteed by `_resolve_config`.
    job_bucket = config.bucket

    @dg.op(
        name=op_name,
        required_resource_keys={
            config.resource_keys.s3,
            config.resource_keys.snowflake,
        },
        tags={"kind": constants.S3},
    )
    def report_op(context: dg.OpExecutionContext, timestamp: str) -> None:
        """Snowflake query result for one report, uploaded to S3."""
        s3_resource = getattr(context.resources, config.resource_keys.s3)
        snowflake_resource = getattr(
            context.resources, config.resource_keys.snowflake
        )
        # ``S3Resource.create_resource()`` returns the boto3 client directly
        # in current Dagster versions, but older code paths still hand back
        # the wrapper. Support both shapes.
        s3_client = (
            s3_resource.get_client()
            if hasattr(s3_resource, "get_client")
            else s3_resource
        )
        report_bucket = report.bucket or job_bucket
        with snowflake_resource.get_connection() as connection:
            metadata = _run_report(
                _ReportContext(
                    connection=connection,
                    s3_client=s3_client,
                    bucket=report_bucket,
                    logger=context.log,
                ),
                report=report,
                timestamp=timestamp,
                config=config,
            )
        for key, value in metadata.items():
            context.add_output_metadata({key: value})

    return report_op


@dataclasses.dataclass(frozen=True)
class _ReportContext:
    """Execution context shared by helpers that run a single report."""

    connection: Any
    s3_client: Any
    bucket: str
    logger: logging.Logger | dg.DagsterLogManager


def _run_report(
    report_context: _ReportContext,
    report: SnowflakeToS3ReportSpec,
    timestamp: str,
    config: S3ExportConfig,
) -> dict[str, Any]:
    """Dispatches to the streaming or COPY INTO implementation.

    Wraps the dispatch in try/except so that failures are logged with the
    report name and elapsed time before re-raising. Successful runs include
    a `duration_seconds` field in the returned metadata.
    """
    mode = report.mode or config.mode
    started = time.monotonic()
    try:
        if mode == "copy_into":
            metadata = _run_copy_into_report(
                report_context, report, timestamp, config
            )
        else:
            metadata = _run_stream_report(
                report_context, report, timestamp, config
            )
    except Exception:
        elapsed = time.monotonic() - started
        report_context.logger.exception(
            "Report '%s' (mode=%s) failed after %.2fs",
            report.name,
            mode,
            elapsed,
        )
        raise
    elapsed = time.monotonic() - started
    report_context.logger.info(
        "Report '%s' (mode=%s) completed in %.2fs",
        report.name,
        mode,
        elapsed,
    )
    metadata["duration_seconds"] = round(elapsed, 3)
    return metadata


def _run_stream_report(
    report_context: _ReportContext,
    report: SnowflakeToS3ReportSpec,
    timestamp: str,
    config: S3ExportConfig,
) -> dict[str, Any]:
    """Streams a query to a temp file and multipart-uploads to S3."""
    file_format = _export_utils.normalize_file_format(
        report.file_format, config.file_format
    )
    chunk_size = report.chunk_size or config.chunk_size
    file_name = _build_file_name(report, timestamp, file_format)
    key = _build_s3_key(report.s3_prefix, file_name)
    deleted_objects = 0
    if report.purge_before_upload:
        purge_prefix = _build_purge_prefix(report.s3_prefix)
        report_context.logger.info(
            "Purging existing objects under s3://%s/%s before upload",
            report_context.bucket,
            purge_prefix,
        )
        deleted_objects = _purge_s3_prefix(
            s3_client=report_context.s3_client,
            bucket=report_context.bucket,
            prefix=purge_prefix,
            logger=report_context.logger,
        )
    report_context.logger.info(
        "Streaming Snowflake query for '%s' (chunk_size=%d, format=%s)",
        report.name,
        chunk_size,
        file_format,
    )
    with _export_utils.temporary_export_path(file_format) as tmp_path:
        rows, columns = _export_utils.stream_query_to_file(
            connection=report_context.connection,
            query=report.query,
            file_format=file_format,
            chunk_size=chunk_size,
            path=tmp_path,
        )
        size_bytes = _file_size(tmp_path)
        report_context.logger.info(
            "Wrote %d rows / %d columns / %d bytes to %s; uploading to "
            "s3://%s/%s",
            rows,
            columns,
            size_bytes,
            tmp_path,
            report_context.bucket,
            key,
        )
        report_context.s3_client.upload_file(
            Filename=tmp_path,
            Bucket=report_context.bucket,
            Key=key,
            ExtraArgs={
                "ContentType": _export_utils.content_type_for(file_format)
            },
        )
    return {
        "mode": "stream",
        "rows": rows,
        "columns": columns,
        "bytes": size_bytes,
        "format": file_format,
        "s3_uri": f"s3://{report_context.bucket}/{key}",
        "purged_objects": deleted_objects,
    }


def _run_copy_into_report(
    report_context: _ReportContext,
    report: SnowflakeToS3ReportSpec,
    timestamp: str,
    config: S3ExportConfig,
) -> dict[str, Any]:
    """Server-side COPY INTO unload from Snowflake to the stage's S3 path."""
    file_format = _export_utils.normalize_file_format(
        report.file_format, config.file_format
    )
    stage = report.stage or config.stage
    assert stage is not None  # Guaranteed by `_validate_report`.
    single_file = (
        report.single_file
        if report.single_file is not None
        else config.single_file
    )
    file_name = _build_file_name(report, timestamp, file_format)
    path_prefix = _build_stage_path(report.s3_prefix, file_name)
    sql = _export_utils.build_copy_into_sql(
        query=report.query,
        stage=stage,
        path_prefix=path_prefix,
        file_format=file_format,
        single_file=single_file,
    )
    report_context.logger.info(
        "Running COPY INTO for '%s' to %s/%s (single_file=%s, format=%s)",
        report.name,
        stage,
        path_prefix,
        single_file,
        file_format,
    )
    utils.log_sql(
        report_context.logger, f"COPY INTO for report '{report.name}'", sql
    )
    cursor = report_context.connection.cursor()
    try:
        cursor.execute(sql)
        rows_unloaded, output_bytes = _summarize_copy_results(
            cursor.fetchall()
        )
    finally:
        cursor.close()
    report_context.logger.info(
        "COPY INTO complete: %d rows / %d bytes written under %s/%s",
        rows_unloaded,
        output_bytes,
        stage,
        path_prefix,
    )
    return {
        "mode": "copy_into",
        "rows": rows_unloaded,
        "bytes": output_bytes,
        "format": file_format,
        "stage_path": f"{stage}/{path_prefix}",
        "single_file": single_file,
    }


def _summarize_copy_results(rows: list[Any]) -> tuple[int, int]:
    """Sums (rows_unloaded, output_bytes) across the COPY result rows.

    Snowflake's COPY INTO unload result includes ``rows_unloaded`` and
    ``output_bytes`` columns; with ``SINGLE = FALSE`` one row per file is
    returned, with ``SINGLE = TRUE`` a single summary row is returned.
    """
    total_rows = 0
    total_bytes = 0
    for row in rows:
        rec = list(row)
        # Snowflake places rows_unloaded at index 0 (or 1 when file_name is
        # present); both layouts include input/output bytes after it.
        if isinstance(rec[0], str):
            # Multi-file layout: [file_name, rows_unloaded, input_bytes,
            # output_bytes, ...].
            total_rows += int(rec[1] or 0)
            total_bytes += int(rec[3] or 0)
        else:
            # Single-row summary: [rows_unloaded, input_bytes,
            # output_bytes, ...].
            total_rows += int(rec[0] or 0)
            total_bytes += int(rec[2] or 0)
    return total_rows, total_bytes


def _build_file_name(
    report: SnowflakeToS3ReportSpec, timestamp: str, file_format: str
) -> str:
    """Builds the file name (or COPY INTO file prefix) for the report."""
    stem = report.file_name_prefix or _export_utils.slugify(report.name)
    return f"{stem}_{timestamp}.{file_format}"


def _build_s3_key(s3_prefix: str, file_name: str) -> str:
    """Builds the env-scoped S3 key for the report payload."""
    cleaned_prefix = s3_prefix.strip().strip("/")
    env_prefix = str(env_id.path).strip("/")
    parts = [part for part in (env_prefix, cleaned_prefix, file_name) if part]
    return "/".join(parts)


def _build_stage_path(s3_prefix: str, file_name: str) -> str:
    """Builds the env-scoped path appended to the Snowflake stage URL."""
    return _build_s3_key(s3_prefix, file_name)


def _build_purge_prefix(s3_prefix: str) -> str:
    """Builds the env-scoped folder prefix (with trailing slash) to purge."""
    cleaned_prefix = s3_prefix.strip().strip("/")
    env_prefix = str(env_id.path).strip("/")
    parts = [part for part in (env_prefix, cleaned_prefix) if part]
    return "/".join(parts) + "/"


def _purge_s3_prefix(
    s3_client: Any,
    bucket: str,
    prefix: str,
    logger: logging.Logger,
) -> int:
    """Deletes every object under ``prefix`` in ``bucket``.

    Returns the number of objects deleted. ``prefix`` must end with ``/`` so
    that only objects inside the intended folder are removed.
    """
    if not prefix.endswith("/"):
        raise ValueError(
            f"Purge prefix must end with '/' to avoid accidental deletion; "
            f"got {prefix!r}."
        )
    paginator = s3_client.get_paginator("list_objects_v2")
    deleted = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        contents = page.get("Contents") or []
        if not contents:
            continue
        batch = [{"Key": obj["Key"]} for obj in contents]
        # ``delete_objects`` accepts up to 1000 keys per request; the
        # paginator yields at most 1000 keys per page by default.
        for start in range(0, len(batch), 1000):
            chunk = batch[start : start + 1000]
            response = s3_client.delete_objects(
                Bucket=bucket, Delete={"Objects": chunk, "Quiet": True}
            )
            errors = response.get("Errors") or []
            if errors:
                raise RuntimeError(
                    f"Failed to delete {len(errors)} object(s) under "
                    f"s3://{bucket}/{prefix}: {errors!r}"
                )
            deleted += len(chunk)
    logger.info("Purged %d object(s) from s3://%s/%s", deleted, bucket, prefix)
    return deleted


def _file_size(path: str) -> int:
    """Size in bytes of a local file."""
    return os.path.getsize(path)
