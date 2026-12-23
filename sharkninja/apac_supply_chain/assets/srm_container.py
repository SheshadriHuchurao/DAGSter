"""SRM Container Loading assets for SFTP to S3 to Snowflake migration.

This module handles the extraction, transformation, and loading of SRM Container Loading data:
1. SFTP -> S3 Raw (compressed)
2. S3 Raw -> S3 Processed (CSV)
3. S3 Processed -> Snowflake

Loads only the latest file daily based on modification date.
"""  # pylint: disable=duplicate-code

import gzip
import io
import os
import re
import tempfile
import zlib
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any, List, Optional, Set, Tuple

import pandas as pd
from boto3.s3.transfer import TransferConfig  # type: ignore
from dagster_aws import s3  # type: ignore
from dagster_snowflake import SnowflakeResource  # type: ignore
from dotenv import load_dotenv  # type: ignore

from dagster import AssetExecutionContext, asset  # type: ignore
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
    PARSE_HEADER_FILE_FORMAT,
    SKIP_HEADER_FILE_FORMAT,
    SRM_CONTAINER_DOWNLOAD_CHUNK_SIZE,
    SRM_CONTAINER_EXCLUDED_FILES,
    SRM_CONTAINER_PROCESS_LATEST_ONLY,
    SRM_CONTAINER_RAW_S3_BASE_PATH,
    SRM_CONTAINER_S3_BASE_PATH,
    SRM_CONTAINER_SFTP_KEEPALIVE_INTERVAL,
    SRM_CONTAINER_SFTP_ROOT_FOLDER,
    SRM_CONTAINER_SFTP_TIMEOUT,
    SRM_CONTAINER_STAGE_NAME,
    SRM_CONTAINER_START_DATE_STR,
    SRM_CONTAINER_TABLE_NAME,
)
from sharkninja.apac_supply_chain.resources import etl
from sharkninja.apac_supply_chain.resources.etl import (
    copy_into_table,
    create_table_with_columns,
    get_loaded_files_from_snowflake,
    infer_columns_from_s3,
)
from sharkninja.apac_supply_chain.resources.utils import (
    FileFormatParams,
    StageParams,
    clean_dataframe,
    create_file_formats,
    create_stage_in_snowflake,
    sanitize_name,
    set_database_and_schema,
)
from sharkninja.common.constants import BUCKET
from sharkninja.common.division import FileDef
from sharkninja.common.utils import upload_to_s3

# Module constants
_SRM_CONTAINER_START_DATE = datetime.strptime(
    SRM_CONTAINER_START_DATE_STR, "%Y-%m-%d"
)
_SRM_CONTAINER_LOG_PREFIX = "SRM CONTAINER |"


class _SrmContainerFileDef(FileDef):  # pylint: disable=too-few-public-methods
    """File definition for SRM Container CSV files."""

    def __init__(self, path: PurePosixPath) -> None:
        super().__init__()
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "extension", "csv")


class _ResumableSFTPReader:  # pylint: disable=too-many-instance-attributes
    """SFTP file reader with automatic reconnect and resume capability."""

    def __init__(  # pylint: disable=too-many-arguments
        self,
        remote_path: str,
        sftp_client: Any,
        sftp_resource: Any,
        context: AssetExecutionContext,
        *,
        chunk_size: int = SRM_CONTAINER_DOWNLOAD_CHUNK_SIZE,
    ):
        self.remote_path = remote_path
        self.sftp_client = sftp_client
        self.sftp_resource = sftp_resource
        self.context = context
        self.chunk_size = chunk_size
        self._offset = 0
        self._file: Any = None
        self._eof = False
        self._candidates = self._build_path_candidates(remote_path)
        self._open()

    @staticmethod
    def _build_path_candidates(remote_path: str) -> List[str]:
        """Build list of candidate paths for reconnect attempts."""  # pylint: disable=unused-argument
        candidates = [remote_path]
        if not remote_path.startswith("/"):
            candidates.append(f"/{remote_path}")
        filename = remote_path.split("/")[-1]
        if filename and filename not in candidates:
            candidates.append(filename)
        return candidates

    def _open(self) -> None:
        """Open SFTP file and seek to current offset."""
        _srm_container_ensure_keepalive(self.sftp_client)
        if self._file is not None:
            try:
                self._file.close()
            except Exception:  # pylint: disable=broad-exception-caught
                pass

        last_exc = None
        for path in self._candidates:
            try:
                self._file = self.sftp_client.open(path, "rb")
                self.remote_path = path
                break
            except Exception as exc:  # pylint: disable=broad-exception-caught
                last_exc = exc

        if self._file is None:
            raise (
                last_exc if last_exc else IOError("Unable to open remote file")
            )

        if self._offset:
            self._file.seek(self._offset)

    def read(self, size: Optional[int] = None) -> bytes:
        """Read data with automatic reconnect on errors."""
        if self._eof:
            return b""

        size = size or self.chunk_size
        chunks = []
        total = 0

        while total < size:
            try:
                to_read = min(self.chunk_size, size - total)
                data = self._file.read(to_read)
                if not data:
                    self._eof = True
                    break
                chunks.append(data)  # type: ignore
                total += len(data)
                self._offset += len(data)
            except Exception as err:  # pylint: disable=broad-exception-caught
                self.context.log.warning(
                    f"{_SRM_CONTAINER_LOG_PREFIX} Read interrupted at {self._offset:,} bytes: {err}"
                )
                try:
                    self.sftp_client = self.sftp_resource.get_client()  # type: ignore
                    self._open()
                except (
                    RuntimeError
                ) as conn_err:  # pylint: disable=broad-exception-caught
                    self.context.log.error(
                        f"{_SRM_CONTAINER_LOG_PREFIX} Reconnect failed: {conn_err}"
                    )
                    raise

        return b"".join(chunks)  # type: ignore

    def close(self) -> None:
        """Close the file."""
        if self._file is not None:
            try:
                self._file.close()
            except Exception:  # pylint: disable=broad-exception-caught
                pass


class _StreamingGzipReader:
    """Streaming gzip compressor for upload."""

    def __init__(
        self,
        upstream: Any,
        level: int = 6,
        chunk_size: int = SRM_CONTAINER_DOWNLOAD_CHUNK_SIZE,
    ) -> None:
        self.upstream = upstream
        self.comp = zlib.compressobj(level=level, wbits=31)
        self.chunk_size = chunk_size
        self._buffer = b""
        self._finished = False

    def read(self, size: Optional[int] = None) -> bytes:
        """Read and compress data."""
        size = size or self.chunk_size
        out = bytearray()

        while len(out) < size:
            if self._buffer:
                take = min(size - len(out), len(self._buffer))
                out += self._buffer[:take]
                self._buffer = self._buffer[take:]
                continue
            if self._finished:
                break
            data = self.upstream.read(self.chunk_size)
            if not data:
                self._buffer = self.comp.flush(zlib.Z_FINISH)
                self._finished = True
                continue
            self._buffer = self.comp.compress(data)

        return bytes(out)

    def close(self) -> None:
        """Close the upstream reader."""
        if hasattr(self.upstream, "close"):
            try:
                self.upstream.close()
            except Exception:  # pylint: disable=broad-exception-caught
                pass


def _srm_container_ensure_keepalive(
    sftp_client: Any,
    interval: int = SRM_CONTAINER_SFTP_KEEPALIVE_INTERVAL,
    timeout: int = SRM_CONTAINER_SFTP_TIMEOUT,
) -> None:
    """Enable TCP keepalive on SFTP connection."""
    try:
        channel = sftp_client.get_channel()
        if hasattr(channel, "get_transport"):
            transport = channel.get_transport()
            if transport:
                transport.set_keepalive(interval)
        if hasattr(channel, "settimeout"):
            channel.settimeout(timeout)
    except Exception:  # pylint: disable=broad-exception-caught
        pass


def _srm_container_extract_date_from_filename(
    file_name: str,
) -> Tuple[str, datetime]:
    """Extract month folder (YYYY-MM) and datetime from filename.

    Args:
        file_name: Filename to parse

    Returns:
        Tuple of (month_year string, datetime object)
    """
    match = re.search(r"(\d{4})(\d{2})(\d{2})", file_name)
    if match:
        year, month, day = match.groups()
        month_year = f"{year}-{month}"
        try:
            return month_year, datetime(int(year), int(month), int(day))
        except ValueError:
            pass
    return "unknown", datetime.min


def _srm_container_stream_to_s3_raw(  # pylint: disable=too-many-arguments
    remote_path: str,
    s3_key: str,
    sftp_client: Any,
    sftp_resource: Any,
    s3_resource: s3.S3Resource,
    *,
    context: AssetExecutionContext,
) -> bool:
    """Stream SFTP file to S3 with gzip compression."""
    try:
        s3_client = s3_resource.get_client()
        config = TransferConfig(
            multipart_threshold=5 * 1024 * 1024,
            multipart_chunksize=8 * 1024 * 1024,
            max_concurrency=4,
            use_threads=True,
        )

        reader = _ResumableSFTPReader(
            remote_path, sftp_client, sftp_resource, context
        )
        gzip_reader = _StreamingGzipReader(reader)

        # Determine content type
        lower = remote_path.lower()
        content_type = None
        if lower.endswith((".xlsx", ".xlsm")):
            content_type = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        elif lower.endswith(".xls"):
            content_type = "application/vnd.ms-excel"
        elif lower.endswith(".csv"):
            content_type = "text/csv"

        extra_args = {"ContentEncoding": "gzip"}
        if content_type:
            extra_args["ContentType"] = content_type

        try:
            s3_client.upload_fileobj(
                gzip_reader,
                BUCKET,
                s3_key,
                ExtraArgs=extra_args,
                Config=config,
            )
            return True
        except (
            RuntimeError
        ) as upload_exc:  # pylint: disable=broad-exception-caught
            context.log.error(
                f"{_SRM_CONTAINER_LOG_PREFIX} Upload failed: "
                f"{type(upload_exc).__name__}: {upload_exc}"
            )
            return False
        finally:
            reader.close()

    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.error(
            f"{_SRM_CONTAINER_LOG_PREFIX} Stream error: {type(exc).__name__}: {exc}"
        )
        return False


def _srm_container_get_processed_files_from_s3(
    s3_resource: s3.S3Resource, context: AssetExecutionContext  # type: ignore
) -> Set[str]:
    """Get set of already processed CSV filenames from S3."""
    s3_client = s3_resource.get_client()  # type: ignore
    processed: Set[str] = set()

    try:
        paginator = s3_client.get_paginator("list_objects_v2")  # type: ignore
        for page in paginator.paginate(  # type: ignore
            Bucket=BUCKET, Prefix=f"{SRM_CONTAINER_S3_BASE_PATH}/"
        ):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".csv"):
                    filename: str = obj["Key"].split("/")[-1]
                    # Only track sanitized files
                    if not any(
                        c in filename
                        for c in ["+", " ", "(", ")", "[", "]", "&", "#"]
                    ):
                        processed.add(filename)

        context.log.info(
            f"{_SRM_CONTAINER_LOG_PREFIX} Found {len(processed)} processed files in S3"
        )
    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.warning(
            f"{_SRM_CONTAINER_LOG_PREFIX} Error scanning S3: {exc}"
        )

    return processed


def _srm_container_get_sftp_files(
    context: AssetExecutionContext, sftp_client: Any
) -> List[Any]:
    """Get file list from SFTP directory."""
    try:
        # Try different path variations
        for attempt_path in [
            SRM_CONTAINER_SFTP_ROOT_FOLDER,
            f"/{SRM_CONTAINER_SFTP_ROOT_FOLDER}",
            f"./{SRM_CONTAINER_SFTP_ROOT_FOLDER}",
        ]:
            try:
                sftp_client.chdir(attempt_path)
                context.log.info(
                    f"{_SRM_CONTAINER_LOG_PREFIX} Connected to: {attempt_path}"
                )
                break
            except Exception:  # pylint: disable=broad-exception-caught
                continue
        else:
            raise FileNotFoundError(
                f"Cannot access folder '{SRM_CONTAINER_SFTP_ROOT_FOLDER}'. "
                "Check credentials and folder name."
            )

        # Get files (not directories)
        file_attrs = sftp_client.listdir_attr()
        files = [
            f
            for f in file_attrs
            if f.filename and not f.filename.startswith(".")
        ]

        context.log.info(
            f"{_SRM_CONTAINER_LOG_PREFIX} Found {len(files)} files in SFTP"
        )

        if SRM_CONTAINER_PROCESS_LATEST_ONLY and files:
            files = [max(files, key=lambda f: f.st_mtime or 0)]
            context.log.info(
                f"{_SRM_CONTAINER_LOG_PREFIX} Processing latest file only"
            )

        return files

    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.error(
            f"{_SRM_CONTAINER_LOG_PREFIX} Error accessing SFTP: {exc}"
        )
        raise


def _srm_container_parse_file(
    file_path: str, filename: str, context: AssetExecutionContext
) -> pd.DataFrame:
    """Parse Excel or CSV file to DataFrame."""
    file_lower: str = filename.lower()
    try:
        if file_lower.endswith((".xlsx", ".xls", ".xlsm", ".xlsb")):
            engine: str = (
                "pyxlsb" if file_lower.endswith(".xlsb") else "openpyxl"
            )
            return pd.read_excel(file_path, engine=engine)  # type: ignore
        if file_lower.endswith(".csv"):
            return pd.read_csv(file_path)  # type: ignore
        context.log.warning(
            f"{_SRM_CONTAINER_LOG_PREFIX} Unsupported file type: {filename}"
        )
    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.error(
            f"{_SRM_CONTAINER_LOG_PREFIX} Parse error for {filename}: {exc}"
        )
    return pd.DataFrame()


def _srm_container_upload_csv_to_s3(
    s3_resource: s3.S3Resource,
    s3_path: str,
    csv_bytes: io.BytesIO,
    context: AssetExecutionContext,
) -> bool:
    """Upload CSV bytes to S3."""
    try:
        file_def = _SrmContainerFileDef(PurePosixPath(s3_path))
        upload_to_s3(s3_resource, file_def, file_like_object=csv_bytes)
        return True
    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.error(f"{_SRM_CONTAINER_LOG_PREFIX} Upload error: {exc}")
        return False


def _srm_container_get_all_s3_files(
    s3_resource: s3.S3Resource, context: AssetExecutionContext
) -> List[Tuple[str, Any]]:
    """Get all processed CSV files from S3 with metadata."""
    s3_client = s3_resource.get_client()
    response = s3_client.list_objects_v2(
        Bucket=BUCKET, Prefix=SRM_CONTAINER_S3_BASE_PATH
    )

    if "Contents" not in response:
        return []

    # Filter CSV files with sanitized names in single pass
    invalid_chars = {"+", " ", "(", ")", "[", "]", "&", "#"}
    file_data = [
        (
            obj["Key"][len(SRM_CONTAINER_S3_BASE_PATH) :].lstrip("/"),
            obj["LastModified"],
        )
        for obj in response["Contents"]
        if obj["Key"].endswith(".csv")
        and not any(c in obj["Key"].split("/")[-1] for c in invalid_chars)
    ]

    context.log.info(
        f"{_SRM_CONTAINER_LOG_PREFIX} Found {len(file_data)} CSV files in S3"
    )
    return file_data


def _srm_container_filter_raw_files(
    files: List[Any],
    already_uploaded: Set[str],  # type: ignore
) -> Tuple[List[Any], dict[str, int]]:
    """Filter files for raw upload based on exclusions, date, and upload status."""
    files_to_upload: List[Any] = []
    skipped: dict[str, int] = {"uploaded": 0, "date": 0, "excluded": 0}

    for file in files:
        if file.filename in SRM_CONTAINER_EXCLUDED_FILES:
            skipped["excluded"] += 1
            continue

        _, file_date = _srm_container_extract_date_from_filename(file.filename)
        if file_date < _SRM_CONTAINER_START_DATE:
            skipped["date"] += 1
            continue

        if f"{sanitize_name(file.filename)}.gz" in already_uploaded:
            skipped["uploaded"] += 1
            continue

        files_to_upload.append(file)  # type: ignore

    return files_to_upload, skipped  # type: ignore


# ============================================================================
# ASSETS
# ============================================================================


@asset
def srm_container_sftp_to_s3_raw(  # pylint: disable=too-many-locals,too-many-branches
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    china_srm_container_sftp_resource: etl.Resource,
) -> None:
    """Stream SRM Container files from SFTP to S3 raw (gzip compressed)."""
    load_dotenv()

    context.log.info(f"{_SRM_CONTAINER_LOG_PREFIX} Starting SFTP → S3 raw")

    sftp_client = china_srm_container_sftp_resource.get_client()
    _srm_container_ensure_keepalive(sftp_client)

    # Get all files from SFTP
    all_files = _srm_container_get_sftp_files(context, sftp_client)
    if not all_files:
        context.log.info(f"{_SRM_CONTAINER_LOG_PREFIX} No files found on SFTP")
        return

    # Always evaluate only the latest SFTP file when configured
    if SRM_CONTAINER_PROCESS_LATEST_ONLY:
        latest_file = max(
            all_files,
            key=lambda file_data: (
                file_data.st_mtime or 0,
                file_data.filename,
            ),
        )
        all_files = [latest_file]
        context.log.info(
            f"{_SRM_CONTAINER_LOG_PREFIX} Latest candidate: {latest_file.filename} "
            f"(mtime={latest_file.st_mtime})"
        )

    # Get already uploaded files
    s3_client = s3_resource.get_client()  # type: ignore
    already_uploaded: Set[str] = set()
    try:
        paginator = s3_client.get_paginator("list_objects_v2")  # type: ignore
        for page in paginator.paginate(  # type: ignore
            Bucket=BUCKET, Prefix=f"{SRM_CONTAINER_RAW_S3_BASE_PATH}/"
        ):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".gz"):
                    already_uploaded.add(obj["Key"].split("/")[-1])  # type: ignore
    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.warning(
            f"{_SRM_CONTAINER_LOG_PREFIX} Error scanning raw S3: {exc}"
        )

    # Filter files to upload
    files_to_upload, skipped = _srm_container_filter_raw_files(
        all_files, already_uploaded
    )

    context.log.info(
        f"{_SRM_CONTAINER_LOG_PREFIX} To upload: {len(files_to_upload)} "
        f"(skipped: {skipped['uploaded']} uploaded, "
        f"{skipped['date']} old, {skipped['excluded']} excluded)"
    )

    if not files_to_upload:
        context.log.info(
            f"{_SRM_CONTAINER_LOG_PREFIX} Latest file skipped by filters"
        )
        return

    # Upload files
    success_count = 0
    for idx, file in enumerate(files_to_upload, 1):
        remote_path = f"{SRM_CONTAINER_SFTP_ROOT_FOLDER}/{file.filename}"
        month_year, _ = _srm_container_extract_date_from_filename(
            file.filename
        )
        base_name = sanitize_name(file.filename)
        s3_key = (
            f"{SRM_CONTAINER_RAW_S3_BASE_PATH}/{month_year}/{base_name}.gz"
        )

        context.log.info(
            f"{_SRM_CONTAINER_LOG_PREFIX} [{idx}/{len(files_to_upload)}] "
            f"Uploading {file.filename}"
        )

        if _srm_container_stream_to_s3_raw(
            remote_path,
            s3_key,
            sftp_client,
            china_srm_container_sftp_resource,
            s3_resource,
            context=context,
        ):
            success_count += 1

    context.log.info(
        f"{_SRM_CONTAINER_LOG_PREFIX} Upload complete: "
        f"{success_count}/{len(files_to_upload)} succeeded"
    )

    if success_count < len(files_to_upload):
        raise RuntimeError(
            f"Failed to upload {len(files_to_upload) - success_count} file(s)"
        )


@asset(deps=["srm_container_sftp_to_s3_raw"])
def srm_container_raw_to_processed(  # pylint: disable=too-many-locals,duplicate-code
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
) -> None:
    """Transform raw gzipped files to processed CSVs."""
    s3_client = s3_resource.get_client()

    # List raw files
    paginator = s3_client.get_paginator("list_objects_v2")  # type: ignore
    raw_keys: List[str] = []
    for page in paginator.paginate(  # type: ignore
        Bucket=BUCKET, Prefix=f"{SRM_CONTAINER_RAW_S3_BASE_PATH}/"
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".gz"):
                raw_keys.append(obj["Key"])  # type: ignore

    if not raw_keys:
        context.log.info(f"{_SRM_CONTAINER_LOG_PREFIX} No raw files found")
        return

    if SRM_CONTAINER_PROCESS_LATEST_ONLY:
        response = s3_client.list_objects_v2(
            Bucket=BUCKET, Prefix=f"{SRM_CONTAINER_RAW_S3_BASE_PATH}/"
        )
        if "Contents" in response:
            latest = max(response["Contents"], key=lambda x: x["LastModified"])
            raw_keys = [latest["Key"]]

    # Get already processed files
    processed_files = _srm_container_get_processed_files_from_s3(
        s3_resource, context
    )

    # Process each raw file
    for raw_key in raw_keys:
        try:
            month_year = raw_key.split("/")[-2]
            gz_name = raw_key.split("/")[-1]
            base_name = gz_name[:-3] if gz_name.endswith(".gz") else gz_name

            csv_basename = base_name.rsplit(".", 1)[0] + ".csv"
            if csv_basename in processed_files:
                continue

            # Decompress
            obj = s3_client.get_object(Bucket=BUCKET, Key=raw_key)
            decompressed = gzip.GzipFile(fileobj=obj["Body"]).read()

            # Parse
            df = _srm_container_parse_file_from_bytes(
                decompressed, base_name, context
            )
            if df.empty:
                continue

            # Transform
            sanitized_filename = sanitize_name(base_name)
            csv_filename = sanitized_filename.rsplit(".", 1)[0] + ".csv"
            df = clean_dataframe(df, csv_filename)

            # Upload
            s3_path = (
                f"{SRM_CONTAINER_S3_BASE_PATH}/{month_year}/{csv_basename}"
            )
            csv_bytes = io.BytesIO(df.to_csv(index=False).encode())
            if _srm_container_upload_csv_to_s3(
                s3_resource, s3_path, csv_bytes, context
            ):
                context.log.info(
                    f"{_SRM_CONTAINER_LOG_PREFIX} ✓ Processed: {raw_key}"
                )

        except Exception as exc:  # pylint: disable=broad-exception-caught
            context.log.error(
                f"{_SRM_CONTAINER_LOG_PREFIX} Failed to process {raw_key}: {exc}"
            )


def _srm_container_parse_file_from_bytes(
    data: bytes, filename: str, context: AssetExecutionContext
) -> pd.DataFrame:
    """Parse file content from bytes."""
    with tempfile.NamedTemporaryFile(
        delete=False, suffix=os.path.splitext(filename)[1]
    ) as tmp:
        tmp.write(data)
        tmp_path = tmp.name
    try:
        return _srm_container_parse_file(tmp_path, filename, context)
    finally:
        try:
            os.remove(tmp_path)
        except Exception:  # pylint: disable=broad-exception-caught
            pass


@asset(deps=["srm_container_raw_to_processed"])
def srm_container_s3_to_snowflake(  # pylint: disable=too-many-locals
    context: AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """Load processed CSVs from S3 to Snowflake."""
    load_dotenv()

    context.log.info(f"{_SRM_CONTAINER_LOG_PREFIX} Starting S3 → Snowflake")

    with snowflake.get_connection() as connection_srm_container:
        set_database_and_schema(
            connection_srm_container,
            context.log,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )

        # Setup stage and formats
        stage_params_srm_container = StageParams(
            logger=context.log,
            s3_resource=s3_resource,
            connection=connection_srm_container,
            stage_name=SRM_CONTAINER_STAGE_NAME,
            s3_path=SRM_CONTAINER_S3_BASE_PATH,
        )

        file_format_params_srm_container = FileFormatParams(
            context=context,
            connection=connection_srm_container,
            parse_format=PARSE_HEADER_FILE_FORMAT,
            skip_format=SKIP_HEADER_FILE_FORMAT,
        )

        create_stage_in_snowflake(stage_params_srm_container)
        create_file_formats(file_format_params_srm_container)

        # Get S3 files
        s3_file_data = _srm_container_get_all_s3_files(s3_resource, context)
        if not s3_file_data:
            context.log.info(f"{_SRM_CONTAINER_LOG_PREFIX} No files in S3")
            return

        # Infer schema
        inferred_columns: Any = infer_columns_from_s3(  # type: ignore
            context, s3_resource, BUCKET, SRM_CONTAINER_S3_BASE_PATH, []
        )

        # Get loaded files
        loaded_files: Set[str] = get_loaded_files_from_snowflake(  # type: ignore
            context,
            connection_srm_container,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
            SRM_CONTAINER_TABLE_NAME,
        )

        # Filter unloaded
        unloaded: List[Tuple[str, Any]] = []
        for path, mod in s3_file_data:
            filename_csv = path.split("/")[-1]
            _, file_date = _srm_container_extract_date_from_filename(path)

            if file_date < _SRM_CONTAINER_START_DATE:
                continue

            if filename_csv not in loaded_files:
                unloaded.append((path, mod))  # type: ignore

        context.log.info(
            f"{_SRM_CONTAINER_LOG_PREFIX} To load: {len(unloaded)}/{len(s3_file_data)} files"
        )

        if not unloaded:
            context.log.info(
                f"{_SRM_CONTAINER_LOG_PREFIX} All files already loaded"
            )
            return

        if SRM_CONTAINER_PROCESS_LATEST_ONLY:
            unloaded = [max(unloaded, key=lambda x: x[1])]  # type: ignore

        # Create table
        create_table_with_columns(
            context,
            connection_srm_container,
            SRM_CONTAINER_TABLE_NAME,
            inferred_columns,
        )

        # Load files
        for idx, (s3_file_path, _) in enumerate(unloaded, 1):  # type: ignore
            stage_path: str = f"@{SRM_CONTAINER_STAGE_NAME}/{s3_file_path}"
            filename: str = s3_file_path.split("/")[-1]  # type: ignore

            context.log.info(
                f"{_SRM_CONTAINER_LOG_PREFIX} [{idx}/{len(unloaded)}] Loading {filename}"
            )
            copy_into_table(
                context,
                connection_srm_container,
                SRM_CONTAINER_TABLE_NAME,
                stage_path,
                SKIP_HEADER_FILE_FORMAT,
            )

        context.log.info(
            f"{_SRM_CONTAINER_LOG_PREFIX} ✓ Loaded {len(unloaded)} files to Snowflake"
        )
