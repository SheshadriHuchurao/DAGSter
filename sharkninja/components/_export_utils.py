"""Shared helpers for components that export Snowflake query results."""

import contextlib
import datetime
import gzip
import os
import re
import tempfile
from io import BytesIO
from typing import Any, Final, Iterator
from zoneinfo import ZoneInfo

import pandas as pd

import dagster as dg

TIMESTAMP_FORMAT: Final = "%Y%m%d_%H%M%S"
SUPPORTED_FILE_FORMATS: Final = frozenset({"csv", "csv.gz", "xlsx", "txt"})
STREAMABLE_FILE_FORMATS: Final = frozenset({"csv", "csv.gz", "txt"})
COPY_INTO_FILE_FORMATS: Final = frozenset({"csv", "csv.gz"})
DEFAULT_CHUNK_SIZE: Final = 50_000
COPY_INTO_MAX_FILE_SIZE_BYTES: Final = 5_368_709_120  # 5 GB


def build_export_job(
    name: str,
    timestamp_op: dg.OpDefinition,
    report_ops: list[dg.OpDefinition],
) -> dg.JobDefinition:
    """Builds an export job that wires every report op to the timestamp op.

    All report ops receive the timestamp op's output as their `timestamp`
    input, allowing them to share a single run-wide timestamp.
    """
    job_name = f"{name}_job"
    timestamp_op_name = timestamp_op.name
    dependencies: dict[str, dict[str, dg.DependencyDefinition]] = {
        timestamp_op_name: {}
    }
    for report_op in report_ops:
        dependencies[report_op.name] = {
            "timestamp": dg.DependencyDefinition(timestamp_op_name)
        }
    graph = dg.GraphDefinition(
        name=f"{job_name}_graph",
        node_defs=[timestamp_op] + report_ops,
        dependencies=dependencies,
    )
    return dg.JobDefinition(
        name=job_name,
        graph_def=graph,
        tags={"domain": name},
        executor_def=dg.multiprocess_executor,
    )


def slugify(value: str) -> str:
    """Slugified value safe for filenames and op names."""
    normalized = value.strip().lower().replace("/", "_")
    normalized = re.sub(r"\s+", "_", normalized)
    normalized = re.sub(r"[^a-z0-9_]+", "_", normalized)
    return normalized.strip("_")


def normalize_file_format(
    report_format: str | None, default_format: str
) -> str:
    """Lower-cased file format string validated against the supported set."""
    file_format = (report_format or default_format).strip().lower()
    if file_format not in SUPPORTED_FILE_FORMATS:
        raise ValueError(
            f"Unsupported file format: {file_format}. "
            f"Supported formats: {sorted(SUPPORTED_FILE_FORMATS)}"
        )
    return file_format


def build_payload(
    dataframe: pd.DataFrame, file_format: str
) -> tuple[bytes, str]:
    """Payload bytes and file extension for the chosen format."""
    if file_format == "csv":
        return _dataframe_to_csv_bytes(dataframe), "csv"
    if file_format == "csv.gz":
        return _dataframe_to_gzip_csv_bytes(dataframe), "csv.gz"
    if file_format == "txt":
        return _dataframe_to_txt_bytes(dataframe), "txt"
    return _dataframe_to_excel_bytes(dataframe), "xlsx"


def current_timestamp(timezone: str) -> str:
    """Current timestamp formatted with `TIMESTAMP_FORMAT` in the given zone."""
    return datetime.datetime.now(ZoneInfo(timezone)).strftime(TIMESTAMP_FORMAT)


def resolve_env_indirection(value: str) -> str | dg.EnvVar:
    """Resolved configuration value, supporting `env:NAME` indirection."""
    cleaned = value.strip()
    if cleaned.lower().startswith("env:"):
        return dg.EnvVar(cleaned.split(":", 1)[1].strip())
    return cleaned


def export_query_to_s3(
    context: dg.AssetExecutionContext,
    query: str,
    key: str,
    bucket: str,
    extra_metadata: dict[str, Any] | None = None,
) -> dg.MaterializeResult:
    """A Snowflake query result streamed to a gzipped CSV in S3, returned as a
    materialization result carrying row, column, and byte-size metadata.

    The result set is read in chunks straight to a temp file so it never fully
    materializes in memory. The ``snowflake`` and ``new_s3_resource`` resources
    are read from ``context``. ``extra_metadata`` is merged into the returned
    materialization metadata so callers can attach domain-specific fields.
    """
    file_format = "csv.gz"
    snowflake_resource = context.resources.snowflake
    s3_resource = context.resources.new_s3_resource
    s3_client = (
        s3_resource.get_client()
        if hasattr(s3_resource, "get_client")
        else s3_resource
    )
    context.log.info("Exporting query to s3://%s/%s", bucket, key)
    with snowflake_resource.get_connection() as connection:
        with temporary_export_path(file_format) as tmp_path:
            rows, columns = stream_query_to_file(
                connection=connection,
                query=query,
                file_format=file_format,
                chunk_size=DEFAULT_CHUNK_SIZE,
                path=tmp_path,
            )
            size_bytes = os.path.getsize(tmp_path)
            context.log.info(
                "Wrote %d rows / %d columns / %d bytes; uploading to "
                "s3://%s/%s",
                rows,
                columns,
                size_bytes,
                bucket,
                key,
            )
            s3_client.upload_file(
                Filename=tmp_path,
                Bucket=bucket,
                Key=key,
                ExtraArgs={"ContentType": content_type_for(file_format)},
            )
    metadata: dict[str, Any] = {
        "rows": rows,
        "columns": columns,
        "bytes": size_bytes,
        "format": file_format,
        "s3_uri": f"s3://{bucket}/{key}",
    }
    if extra_metadata:
        metadata.update(extra_metadata)
    return dg.MaterializeResult(metadata=metadata)


def _dataframe_to_csv_bytes(dataframe: pd.DataFrame) -> bytes:
    """CSV payload bytes built from a dataframe."""
    return dataframe.to_csv(index=False).encode("utf-8")


def _dataframe_to_gzip_csv_bytes(dataframe: pd.DataFrame) -> bytes:
    """Gzip-compressed CSV payload bytes built from a dataframe."""
    return gzip.compress(_dataframe_to_csv_bytes(dataframe))


def _dataframe_to_txt_bytes(dataframe: pd.DataFrame) -> bytes:
    """Pipe-delimited text payload bytes built from a dataframe."""
    return dataframe.to_csv(index=False, sep="|").encode("utf-8")


def _dataframe_to_excel_bytes(dataframe: pd.DataFrame) -> bytes:
    """Excel (xlsx) payload bytes built from a dataframe."""
    buffer = BytesIO()
    dataframe.to_excel(buffer, index=False)
    return buffer.getvalue()


def content_type_for(file_format: str) -> str:
    """Best-effort `Content-Type` header for the given file format."""
    if file_format == "csv":
        return "text/csv"
    if file_format == "csv.gz":
        return "application/gzip"
    if file_format == "xlsx":
        return (
            "application/vnd.openxmlformats-officedocument."
            "spreadsheetml.sheet"
        )
    return "text/plain"


def file_extension_for(file_format: str) -> str:
    """File extension corresponding to a file format string."""
    return file_format


@contextlib.contextmanager
def temporary_export_path(file_format: str) -> Iterator[str]:
    """Context manager yielding a writable temp file path that is deleted on exit."""
    fd, path = tempfile.mkstemp(suffix=f".{file_format}")
    os.close(fd)
    try:
        yield path
    finally:
        try:
            os.remove(path)
        except OSError:
            pass


def stream_query_to_file(
    connection: Any,
    query: str,
    file_format: str,
    chunk_size: int,
    path: str,
) -> tuple[int, int]:
    """Streams a Snowflake query result chunk-by-chunk to a local file.

    Pandas reads the result set in chunks of `chunk_size` rows so the entire
    table never lives in memory at once. Each chunk is appended to the file
    in the requested format. Returns `(rows_written, column_count)`.

    `xlsx` is buffered through pandas `to_excel` because the format is
    inherently non-streamable; callers that need true streaming should prefer
    `csv`, `csv.gz`, or `txt`.
    """
    if file_format == "xlsx":
        return _write_excel_chunks(connection, query, chunk_size, path)
    if file_format == "csv.gz":
        return _write_gzip_csv_chunks(
            connection, query, chunk_size, path, sep=","
        )
    sep = "|" if file_format == "txt" else ","
    return _write_text_chunks(connection, query, chunk_size, path, sep=sep)


def _write_text_chunks(
    connection: Any,
    query: str,
    chunk_size: int,
    path: str,
    sep: str,
) -> tuple[int, int]:
    """Streams chunks to a plain (uncompressed) delimited text file."""
    with open(path, "w", newline="", encoding="utf-8") as handle:
        return _write_chunks_to_handle(
            connection, query, chunk_size, handle, sep
        )


def _write_gzip_csv_chunks(
    connection: Any,
    query: str,
    chunk_size: int,
    path: str,
    sep: str,
) -> tuple[int, int]:
    """Streams chunks to a gzip-compressed delimited text file."""
    with gzip.open(path, "wt", newline="", encoding="utf-8") as handle:
        return _write_chunks_to_handle(
            connection, query, chunk_size, handle, sep
        )


def _write_chunks_to_handle(
    connection: Any,
    query: str,
    chunk_size: int,
    handle: Any,
    sep: str,
) -> tuple[int, int]:
    """Writes streaming chunks of `pd.read_sql` to an open file handle."""
    rows_written = 0
    column_count = 0
    header_written = False
    for chunk in pd.read_sql(query, connection, chunksize=chunk_size):
        chunk.to_csv(handle, index=False, header=not header_written, sep=sep)
        header_written = True
        rows_written += len(chunk)
        column_count = chunk.shape[1]
    return rows_written, column_count


def _write_excel_chunks(
    connection: Any, query: str, chunk_size: int, path: str
) -> tuple[int, int]:
    """Buffers chunks into a single dataframe then writes one xlsx file."""
    chunks = list(pd.read_sql(query, connection, chunksize=chunk_size))
    if not chunks:
        empty = pd.DataFrame()
        empty.to_excel(path, index=False)
        return 0, 0
    combined = pd.concat(chunks, ignore_index=True)
    combined.to_excel(path, index=False)
    return combined.shape[0], combined.shape[1]


def build_copy_into_sql(
    query: str,
    stage: str,
    path_prefix: str,
    file_format: str,
    single_file: bool,
) -> str:
    """SQL for a Snowflake `COPY INTO @stage` server-side unload.

    The unload runs entirely on the Snowflake side, parallelized across the
    warehouse's threads, and writes directly to the stage's underlying S3
    location. No data is streamed through the Dagster worker.

    `single_file=True` produces one consolidated file (capped by
    `COPY_INTO_MAX_FILE_SIZE_BYTES`, 5 GB). `single_file=False` produces
    multiple files in parallel for unbounded volumes.
    """
    if file_format not in COPY_INTO_FILE_FORMATS:
        raise ValueError(
            f"COPY INTO mode supports only {sorted(COPY_INTO_FILE_FORMATS)}; "
            f"got {file_format!r}."
        )
    compression = "GZIP" if file_format == "csv.gz" else "NONE"
    cleaned_stage = stage.strip().lstrip("@")
    cleaned_prefix = path_prefix.strip().strip("/")
    target = (
        f"@{cleaned_stage}/{cleaned_prefix}"
        if cleaned_prefix
        else f"@{cleaned_stage}"
    )
    return (
        f"COPY INTO {target}\n"
        f"FROM (\n{query}\n)\n"
        f"FILE_FORMAT = (\n"
        f"  TYPE = CSV\n"
        f"  FIELD_DELIMITER = ','\n"
        f"  FIELD_OPTIONALLY_ENCLOSED_BY = '\"'\n"
        f"  NULL_IF = ('')\n"
        f"  COMPRESSION = {compression}\n"
        f")\n"
        f"HEADER = TRUE\n"
        f"OVERWRITE = TRUE\n"
        f"SINGLE = {'TRUE' if single_file else 'FALSE'}\n"
        f"MAX_FILE_SIZE = {COPY_INTO_MAX_FILE_SIZE_BYTES}\n"
    )
