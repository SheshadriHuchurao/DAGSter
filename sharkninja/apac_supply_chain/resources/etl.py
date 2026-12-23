"""ETL functions for apac supply chain"""

import datetime
import gzip
import io
import logging
import os
import re
import socket
import time
from typing import Any, Final, List, NoReturn, Optional

import pandas as pd
import paramiko
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from snowflake.connector.errors import DatabaseError, ProgrammingError

import dagster
from dagster import AssetExecutionContext
from sharkninja.apac_supply_chain.resources.etl_transfer_helpers import (
    SftpBatchUploadConfig,
    SftpTransferResources,
    TransferRetryConfig,
    _DownloadErrorDetails,
    _DownloadRuntime,
    _RemoteFileMetadata,
    create_temp_download_path,
    reconnect_sftp_client,
    remove_temp_file,
)

load_dotenv()

_PORT: Final = 22
_MAX_RETRIES: Final = 3
_RETRY_DELAY: Final = 2  # seconds
_BATCH_RETRY_PASSES: Final = 3


class Resource(dagster.ConfigurableResource):
    """An SFTP resource."""

    host: str
    username: str
    password: str

    def get_client(self) -> paramiko.SFTPClient:
        """Returns an SFTP client with retry logic for network issues.

        Documentation for the SFTP client is at
        `https://docs.paramiko.org/en/stable/api/sftp.html`.
        """
        last_error = None

        # Log connection attempt (without password)
        logging.info(
            "SFTP: Connecting to %s:%s as user '%s'",
            self.host,
            _PORT,
            self.username,
        )
        for attempt in range(1, _MAX_RETRIES + 1):
            try:
                transport = paramiko.Transport((self.host, _PORT))
                transport.connect(
                    username=self.username, password=self.password
                )
                client = paramiko.SFTPClient.from_transport(transport)
                assert client
                logging.info("SFTP: Successfully connected to %s", self.host)
                return client
            except paramiko.AuthenticationException as e:
                # Authentication errors should not be retried
                logging.error(
                    "SFTP authentication failed for user '%s' on %s.",
                    self.username,
                    self.host,
                )
                raise ValueError(
                    f"SFTP authentication failed for user '{self.username}' on {self.host}. "
                    f"Check PO_SO_SFTP_USERNAME and PO_SO_SFTP_PASSWORD in .env file."
                ) from e
            except (socket.gaierror, socket.error, OSError) as e:
                last_error = e
                if attempt < _MAX_RETRIES:
                    delay = _RETRY_DELAY * attempt  # Exponential backoff
                    logging.warning(
                        "SFTP connection to %s failed (attempt %d/%d): %s. Retrying in %ds...",
                        self.host,
                        attempt,
                        _MAX_RETRIES,
                        e,
                        delay,
                    )
                    time.sleep(delay)
                else:
                    logging.error(
                        "SFTP connection to %s failed after %d attempts: %s",
                        self.host,
                        _MAX_RETRIES,
                        e,
                    )

        # If all retries failed, raise the last error
        raise last_error  # type: ignore


def create_file_format(
    context, connection, file_format_name, parse_header, skip_header
):
    """
    Create a Snowflake file format using the provided parameters.
    """
    file_type = "CSV"
    trim_space = True
    field_enclosed_by = '"'
    null_if = ("", "NULL")
    sql = f"CREATE OR REPLACE FILE FORMAT {file_format_name}\nTYPE = {file_type}\n"

    if parse_header:
        sql += "PARSE_HEADER = TRUE\n"
    elif skip_header is not None:
        sql += f"SKIP_HEADER = {skip_header}\n"
    else:
        sql += "PARSE_HEADER = FALSE\n"

    if trim_space:
        sql += "TRIM_SPACE = TRUE\n"

    if field_enclosed_by:
        sql += f"FIELD_OPTIONALLY_ENCLOSED_BY = '{field_enclosed_by}'\n"

    if null_if:
        null_values = ", ".join(f"'{val}'" for val in null_if)
        sql += f"NULL_IF = ({null_values})\n"

    sql += ";"

    context.log.info(f"Creating file format: {file_format_name}")
    context.log.info(f"SQL Statement to be executed in snowflake: {sql}")

    cursor = connection.cursor()
    cursor.execute(sql)
    cursor.close()

    context.log.info(f"File format '{file_format_name}' created successfully.")


def create_table_using_infer_schema(
    context, connection, table_name, full_stage_path, file_format_name_parse
):
    """
    Create a table using INFER_SCHEMA from staged CSV files.
    """
    context.log.info("Creating table using INFER_SCHEMA...")
    create_table_sql = f"""
    CREATE OR REPLACE TABLE {table_name.upper()}
    USING TEMPLATE (
      SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
      FROM TABLE(
        INFER_SCHEMA(
          LOCATION => '{full_stage_path}',
          FILE_FORMAT => '{file_format_name_parse}'
        )
      ) ORDER BY ORDER_ID
    );
    """
    context.log.info(f"SQL for table creation:\n{create_table_sql}")
    context.log.info(f"Table name: {table_name}")

    try:
        cursor = connection.cursor()
        cursor.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")
        db_schema = cursor.fetchall()
        context.log.info(f"Current database and schema: {db_schema}")

        context.log.info(
            f"Creating table '{table_name}' from staged files in '{full_stage_path}'"
        )
        cursor.execute(create_table_sql)
        db_table = cursor.fetchall()
        context.log.info(f"Snowflake execution statement : {db_table}")
        cursor.close()

    except (ProgrammingError, DatabaseError) as e:
        context.log.error(f"Error creating table '{table_name}': {str(e)}")


def copy_into_table(
    context, connection, table_name, full_stage_path, file_format_name_skip
):
    """
    Copy data into Snowflake table using COPY INTO.
    """
    context.log.info("Loading data into table using COPY INTO...")
    copy_into_sql = f"""
    COPY INTO {table_name.upper()}
    FROM '{full_stage_path}'
    FILE_FORMAT = (FORMAT_NAME = '{file_format_name_skip}');
    """
    context.log.info(f"Copy into SQL:\n{copy_into_sql}")

    try:
        cursor = connection.cursor()
        cursor.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")
        db_schema = cursor.fetchall()
        context.log.info(f"Current database and schema: {db_schema}")

        context.log.info(
            f"Loading data into '{table_name}' from stage '{full_stage_path}'"
        )
        cursor.execute(copy_into_sql)
        db_table_copy = cursor.fetchall()
        context.log.info(f"Snowflake execution statement : {db_table_copy}")
        context.log.info(f"Data loaded successfully into '{table_name}'.")
        cursor.close()

    except (ProgrammingError, DatabaseError) as e:
        context.log.error(f"Error loading data into '{table_name}': {str(e)}")


def create_table_using_infer_schema_parse_columns(
    context, connection, table_name, stage_path, file_format_name
):
    """
    Create table with all columns converted to VARCHAR after inferring schema.
    """
    cursor = connection.cursor()

    # Step 1: Get inferred schema
    context.log.info(
        "Inferring schema from stage file | "
        f"table={table_name} | stage_path={stage_path} | "
        f"file_format={file_format_name}"
    )
    cursor.execute(
        f"""
        SELECT COLUMN_NAME, TYPE
        FROM TABLE(INFER_SCHEMA(
            LOCATION => '{stage_path}',
            FILE_FORMAT => '{file_format_name}'
        ));
        """
    )
    inferred_schema = cursor.fetchall()
    context.log.info(
        f"Infer schema returned {len(inferred_schema)} column(s) for {table_name}"
    )
    if not inferred_schema:
        cursor.close()
        raise RuntimeError(
            "INFER_SCHEMA returned no columns; verify staged file path and format. "
            f"table={table_name} | stage_path={stage_path}"
        )

    # Step 2: Convert all columns to VARCHAR
    adjusted_columns = [
        f'"{col_name}" VARCHAR' for col_name, _ in inferred_schema
    ]

    # Step 3: Create table
    create_stmt = f"CREATE OR REPLACE TABLE {table_name} ({', '.join(adjusted_columns)});"
    context.log.info(f"SQL Statement for Creating table: {create_stmt}")
    cursor.execute(create_stmt)
    context.log.info("Table created successfully.")
    cursor.close()


def create_table_with_columns(context, connection, table_name, column_list):
    """
    Create table using predefined column list from constants.
    All columns are created as VARCHAR type.

    Args:
        context: Dagster execution context
        connection: Snowflake connection
        table_name: Name of table to create
        column_list: List of column names from constants
    """
    cursor = connection.cursor()

    context.log.info(
        f"Creating table '{table_name}' (if not exists) with {len(column_list)} predefined columns"
    )

    # Convert all columns to VARCHAR with proper quoting
    columns_def = [f'"{col}" VARCHAR' for col in column_list]

    # Create table statement - IF NOT EXISTS preserves existing data
    create_stmt = (
        f"CREATE TABLE IF NOT EXISTS {table_name} ({', '.join(columns_def)});"
    )

    context.log.info("═══════════════════════════════════════════════════")
    context.log.info("EXECUTING CREATE TABLE STATEMENT")
    context.log.info("═══════════════════════════════════════════════════")
    context.log.info(f"SQL Statement:\n{create_stmt}")

    try:
        cursor.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")
        db_schema = cursor.fetchall()
        context.log.info(f"Current database and schema: {db_schema}")

        cursor.execute(create_stmt)
        result = cursor.fetchall()

        context.log.info("═══════════════════════════════════════════════════")
        context.log.info("SNOWFLAKE RESPONSE")
        context.log.info("═══════════════════════════════════════════════════")
        context.log.info(
            f"Response: {result if result else 'Table ready (created or already exists)'}"
        )
        context.log.info(
            f"✓ Table '{table_name}' ready with {len(column_list)} columns (data will be appended)."
        )
        context.log.info("═══════════════════════════════════════════════════")
        cursor.close()

    except (ProgrammingError, DatabaseError) as e:
        context.log.error(f"Error creating table '{table_name}': {str(e)}")
        cursor.close()
        raise


def get_current_utc_date_folder() -> str:
    """Return current UTC timestamp folder in YYYY-MM-DD-HH-MM-SS format."""
    return datetime.datetime.now(datetime.timezone.utc).strftime(
        "%Y-%m-%d-%H-%M-%S"
    )


def sanitize_sheet_name_with_regex(
    sheet_name: str, allowed_chars_regex: str
) -> str:
    """Sanitize a sheet name for table and S3 naming using a regex."""
    sanitized = re.sub(allowed_chars_regex, "_", sheet_name.lower())
    sanitized = re.sub(r"_+", "_", sanitized)
    return sanitized.strip("_")


def extract_trailing_yyyymmdd(file_name: str) -> Optional[datetime.date]:
    """Extract a trailing YYYYMMDD date from the file stem if present."""
    stem = file_name.rsplit(".", 1)[0]
    matched = re.search(r"(\d{8})$", stem)
    if not matched:
        return None
    try:
        return datetime.datetime.strptime(matched.group(1), "%Y%m%d").date()
    except ValueError:
        return None


def sort_files_by_trailing_yyyymmdd(file_objects: List[Any]) -> List[Any]:
    """Sort SharePoint-like file objects by trailing date then modified time."""

    def _sort_key(file_obj: Any) -> tuple[datetime.date, str]:
        return (
            extract_trailing_yyyymmdd(file_obj.name) or datetime.date.min,
            file_obj.properties.get("lastModifiedDateTime", ""),
        )

    return sorted(file_objects, key=_sort_key, reverse=True)


def find_header_row(df_raw, context, file_name, required_columns):
    """Find header row by searching for specific key column names.

    Args:
        df_raw: Raw DataFrame without header
        context: Dagster execution context
        file_name: Name of the file being processed
        required_columns: List of required column names to search for

    Returns:
        int: Row index of header (0-based)
    """
    context.log.debug(f"Searching for header row in {file_name}")
    max_search_rows = min(50, len(df_raw))

    for row_idx in range(max_search_rows):
        row_values = df_raw.iloc[row_idx].astype(str).str.strip().str.lower()
        normalized_values = [
            val.replace(".", "").replace("  ", " ").strip()
            for val in row_values
        ]

        matches = 0
        matched_columns = []
        for required_col in required_columns:
            normalized_required = (
                required_col.replace(".", "").replace("  ", " ").strip()
            )
            if any(
                normalized_required in norm_val
                or norm_val in normalized_required
                for norm_val in normalized_values
                if norm_val and norm_val != "nan"
            ):
                matches += 1
                matched_columns.append(required_col)

        if matches >= len(required_columns):
            context.log.info(
                f"✓ Found header at row {row_idx} in {file_name} "
                f"(matched {matches}/{len(required_columns)})"
            )
            return row_idx

    context.log.warning(f"⚠ No header row found in {file_name}, using row 0")
    return 0


def trim_at_empty_row(df, context, file_name):
    """Remove all rows after the first completely empty row.

    Args:
        df: DataFrame to trim
        context: Dagster execution context
        file_name: Name of the file being processed

    Returns:
        Trimmed DataFrame
    """
    for idx in range(len(df)):
        row = df.iloc[idx]
        if row.isna().all() or (row.astype(str).str.strip() == "").all():
            context.log.info(
                f"Found empty row at index {idx} in {file_name}, "
                f"trimming from {len(df)} to {idx} rows"
            )
            return df.iloc[:idx].copy()

    return df


def read_file_from_sftp(
    sftp_client, relative_path, full_path, context, file_type_handlers
):
    """Download and read file from SFTP with smart header detection.

    Args:
        sftp_client: SFTP client instance
        relative_path: Relative path of the file
        full_path: Full SFTP path of the file
        context: Dagster execution context
        file_type_handlers: Dict of file extension handlers

    Returns:
        Tuple of (success, DataFrame, row_count)
    """
    context.log.info(f"Reading file: {relative_path}")

    try:
        file_stream = io.BytesIO()
        context.log.debug(f"Downloading from SFTP: {full_path}")
        sftp_client.getfo(full_path, file_stream)
        file_stream.seek(0)

        file_size = file_stream.getbuffer().nbytes
        if not file_stream or file_size == 0:
            context.log.warning(f"⚠ File {relative_path} is empty")
            return False, pd.DataFrame(), 0

        context.log.debug(f"Downloaded {file_size} bytes")

        file_name_lower = relative_path.lower()
        filename = os.path.basename(relative_path)

        # Use handler based on file extension
        for ext, handler in file_type_handlers.items():
            if file_name_lower.endswith(ext):
                return handler(file_stream, filename, context)

        context.log.warning(f"⚠ Unsupported file type: {relative_path}")
        return False, pd.DataFrame(), 0

    except (OSError, ValueError, pd.errors.ParserError) as exc:
        context.log.error(f"✗ Error reading {relative_path}: {exc}")
        return False, pd.DataFrame(), 0


def get_loaded_files_from_snowflake(
    context, connection, database, schema, table_name
):
    """Get files already loaded into Snowflake.

    Args:
        context: Dagster execution context
        connection: Snowflake connection
        database: Database name
        schema: Schema name
        table_name: Table name

    Returns:
        Set of file names already loaded
    """
    context.log.info("Checking Snowflake for already loaded files")
    cursor = connection.cursor()

    try:
        cursor.execute(f"DESCRIBE TABLE {database}.{schema}.{table_name}")
        columns_info = cursor.fetchall()
        existing_columns = {row[0].lower() for row in columns_info}

        if "file_name" not in existing_columns:
            context.log.error("⚠ Table missing 'file_name' column!")
            cursor.close()
            return set()

        cursor.execute(
            f'SELECT DISTINCT "file_name" '
            f'FROM {database}.{schema}.{table_name} WHERE "file_name" IS NOT NULL'
        )

        loaded_files = {row[0] for row in cursor.fetchall() if row[0]}
        context.log.info(
            f"✓ Found {len(loaded_files)} loaded files in Snowflake"
        )
        cursor.close()
        return loaded_files

    except (DatabaseError, ProgrammingError):
        context.log.info("Table does not exist yet (first run)")
        cursor.close()
        return set()


def infer_columns_from_s3(
    context, s3_resource, bucket, s3_base_path, default_columns
):
    """Infer column names from latest CSV file in S3 based on LastModified timestamp.

    Args:
        context: Dagster execution context
        s3_resource: S3 resource instance
        bucket: S3 bucket name
        s3_base_path: S3 base path
        default_columns: Default columns to use if inference fails

    Returns:
        List of column names
    """
    context.log.info("Inferring columns from latest S3 file")
    s3_client = s3_resource.get_client()

    try:
        paginator = s3_client.get_paginator("list_objects_v2")
        csv_files = []
        for page in paginator.paginate(
            Bucket=bucket, Prefix=f"{s3_base_path}/"
        ):
            csv_files.extend(
                obj
                for obj in page.get("Contents", [])
                if obj["Key"].endswith(".csv")
            )

        if not csv_files:
            context.log.warning("⚠ No CSV files found in S3")
            return default_columns

        # Sort by LastModified to get the latest file
        latest_file = max(csv_files, key=lambda x: x["LastModified"])
        latest_file_key = latest_file["Key"]
        context.log.info(
            f"Inferring columns from latest file: {latest_file_key} "
            f"(modified: {latest_file['LastModified']})"
        )

        file_obj = s3_client.get_object(Bucket=bucket, Key=latest_file_key)
        dataframe = pd.read_csv(io.BytesIO(file_obj["Body"].read()), nrows=1)

        # Return all columns as-is (clean_dataframe already added file_name and created_timestamp)
        result = list(dataframe.columns)
        context.log.info(
            f"✓ Inferred {len(result)} columns from latest S3 file"
        )
        return result

    except (ClientError, OSError, pd.errors.ParserError) as exc:
        context.log.warning(f"⚠ Error inferring columns: {exc}")
        return default_columns


def ensure_sftp_keepalive(
    sftp_client: Any, interval: int = 30, timeout: int = 300
) -> None:
    """Set keepalive on an SFTP transport to prevent connection drops."""
    try:
        channel = sftp_client.get_channel()
        if hasattr(channel, "get_transport"):
            transport = channel.get_transport()
            if transport:
                transport.set_keepalive(interval)
        if hasattr(channel, "settimeout"):
            channel.settimeout(timeout)
    except (AttributeError, OSError, paramiko.SSHException):
        pass


def get_sftp_files(
    context: AssetExecutionContext,
    sftp_client: Any,
    sftp_folder: str,
    *,
    latest_batch_only: bool,
) -> List[Any]:
    """List files in an SFTP folder, optionally filtering to the latest batch date."""
    try:
        file_attrs = sftp_client.listdir_attr(sftp_folder)
    except FileNotFoundError as exc:
        raise FileNotFoundError(
            f"Cannot access SFTP folder '{sftp_folder}'. "
            "Check credentials and that the path exists."
        ) from exc
    files = [
        f for f in file_attrs if f.filename and not f.filename.startswith(".")
    ]
    if not files:
        context.log.info(f"No files found in {sftp_folder}")
        return []
    if not latest_batch_only:
        return files
    latest_mtime = max(f.st_mtime or 0 for f in files)
    latest_date = datetime.date.fromtimestamp(latest_mtime)
    return [
        f
        for f in files
        if datetime.date.fromtimestamp(f.st_mtime or 0) == latest_date
    ]


def _get_remote_file_metadata(
    current_client: Any,
    remote_path: str,
    context: AssetExecutionContext,
) -> _RemoteFileMetadata:
    """Return best-effort stat metadata for logging and completeness checks."""
    try:
        stat_obj = current_client.stat(remote_path)
        metadata = _RemoteFileMetadata(
            total_size=getattr(stat_obj, "st_size", 0) or 0,
            file_mode=getattr(stat_obj, "st_mode", None),
            file_uid=getattr(stat_obj, "st_uid", None),
            file_gid=getattr(stat_obj, "st_gid", None),
        )
        context.log.info(
            "SFTP remote stat | "
            f"path={remote_path} | size={metadata.total_size} | "
            f"mode={metadata.file_mode} | uid={metadata.file_uid} | gid={metadata.file_gid}"
        )
        return metadata
    except (OSError, paramiko.SSHException):
        return _RemoteFileMetadata(0, None, None, None)


def _download_with_resume(
    current_client: Any,
    remote_path: str,
    temp_path: str,
    retry_config: TransferRetryConfig,
) -> None:
    """Resume-or-start a remote download into temp_path."""
    ensure_sftp_keepalive(
        current_client,
        retry_config.keepalive_interval,
        retry_config.sftp_timeout,
    )
    downloaded = os.path.getsize(temp_path)
    with open(temp_path, "ab") as local_file:
        remote_file = current_client.open(remote_path, "rb")
        try:
            if downloaded:
                remote_file.seek(downloaded)
            while True:
                chunk = remote_file.read(retry_config.chunk_size)
                if not chunk:
                    break
                local_file.write(chunk)
        finally:
            remote_file.close()


def _download_via_getfo(
    current_client: Any,
    remote_path: str,
    temp_path: str,
    retry_config: TransferRetryConfig,
) -> None:
    """Fallback download path for servers that fail on file().read()."""
    ensure_sftp_keepalive(
        current_client,
        retry_config.keepalive_interval,
        retry_config.sftp_timeout,
    )
    with open(temp_path, "wb") as local_file:
        current_client.getfo(remote_path, local_file)


def _log_download_error(
    context: AssetExecutionContext,
    details: _DownloadErrorDetails,
) -> None:
    """Log detailed transfer diagnostics for retry troubleshooting."""
    err_no = getattr(details.err, "errno", None)
    err_text = getattr(details.err, "strerror", None)
    context.log.warning(
        "Download error "
        f"(attempt {details.attempt}/{details.max_retries}) | "
        f"path={details.remote_path} | downloaded={details.downloaded_now} | "
        f"total_size={details.metadata.total_size or 'unknown'} | "
        f"mode={details.metadata.file_mode} | "
        f"uid={details.metadata.file_uid} | gid={details.metadata.file_gid} | "
        f"error={type(details.err).__name__}(errno={err_no}, strerror={err_text}) | "
        f"repr={repr(details.err)}"
    )


def _raise_download_failure(
    remote_path: str,
    downloaded_now: int,
    metadata: _RemoteFileMetadata,
    err: BaseException,
) -> NoReturn:
    """Raise a normalized transfer failure error after all retries."""
    raise RuntimeError(
        "SFTP download failed after retries | "
        f"path={remote_path} | "
        f"total_size={metadata.total_size or 'unknown'} | "
        f"downloaded={downloaded_now} | "
        f"last_error={type(err).__name__} | "
        f"repr={repr(err)}"
    ) from err


def _validate_download_size(
    temp_path: str,
    metadata: _RemoteFileMetadata,
) -> None:
    """Ensure a stat-informed transfer completed fully."""
    actual_size = os.path.getsize(temp_path)
    if metadata.total_size and actual_size < metadata.total_size:
        raise IOError(
            f"Incomplete download: {actual_size}/{metadata.total_size} bytes"
        )


def _handle_download_attempt_error(
    runtime: _DownloadRuntime,
    current_client: Any,
    attempt: int,
    err: BaseException,
) -> tuple[Any, Optional[BaseException], bool]:
    """Handle one failed resume attempt; returns updated client and fallback status."""
    downloaded_now = os.path.getsize(runtime.temp_path)
    _log_download_error(
        runtime.context,
        _DownloadErrorDetails(
            err=err,
            attempt=attempt,
            remote_path=runtime.remote_path,
            downloaded_now=downloaded_now,
            metadata=runtime.metadata,
            max_retries=runtime.retry_config.max_retries,
        ),
    )

    if downloaded_now == 0:
        try:
            current_client = reconnect_sftp_client(
                current_client, runtime.sftp_resource
            )
            _download_via_getfo(
                current_client,
                runtime.remote_path,
                runtime.temp_path,
                runtime.retry_config,
            )
            runtime.context.log.info(
                "SFTP fallback download via getfo succeeded | "
                f"path={runtime.remote_path}"
            )
            _validate_download_size(runtime.temp_path, runtime.metadata)
            return current_client, None, True
        except (OSError, paramiko.SSHException) as fallback_err:
            runtime.context.log.warning(
                "SFTP fallback getfo failed | "
                f"path={runtime.remote_path} | "
                f"error={type(fallback_err).__name__} | "
                f"repr={repr(fallback_err)}"
            )
            return current_client, fallback_err, False

    if attempt >= runtime.retry_config.max_retries:
        _raise_download_failure(
            runtime.remote_path,
            downloaded_now,
            runtime.metadata,
            err,
        )

    try:
        current_client = reconnect_sftp_client(
            current_client, runtime.sftp_resource
        )
    except (OSError, paramiko.SSHException) as reconnect_err:
        runtime.context.log.warning(
            "SFTP reconnect failed after download error | "
            f"path={runtime.remote_path} | "
            f"error={type(reconnect_err).__name__} | "
            f"repr={repr(reconnect_err)}"
        )
    time.sleep(min(5 * attempt, 20))
    return current_client, err, False


def download_sftp_file_to_temp(
    remote_path: str,
    context: AssetExecutionContext,
    *,
    sftp_client: Any,
    sftp_resource: Any,
    retry_config: TransferRetryConfig,
) -> str:
    """Download an SFTP file to a local temp file with chunked retry logic.

    Returns the path to the temp file (caller is responsible for cleanup).
    """
    temp_path = create_temp_download_path()
    current_client = sftp_client
    last_error: Optional[BaseException] = None
    metadata = _get_remote_file_metadata(current_client, remote_path, context)
    runtime = _DownloadRuntime(
        remote_path=remote_path,
        temp_path=temp_path,
        context=context,
        sftp_resource=sftp_resource,
        retry_config=retry_config,
        metadata=metadata,
    )

    try:
        for attempt in range(1, retry_config.max_retries + 1):
            try:
                _download_with_resume(
                    current_client,
                    remote_path,
                    temp_path,
                    retry_config,
                )
                _validate_download_size(temp_path, metadata)
                return temp_path
            except (OSError, paramiko.SSHException) as err:
                current_client, last_error, fallback_success = (
                    _handle_download_attempt_error(
                        runtime,
                        current_client,
                        attempt,
                        err,
                    )
                )
                if fallback_success:
                    return temp_path

        _raise_download_failure(
            remote_path,
            os.path.getsize(temp_path),
            metadata,
            last_error or RuntimeError("Unknown download failure"),
        )
    except (OSError, paramiko.SSHException, RuntimeError) as exc:
        if last_error is None:
            last_error = exc
        context.log.error(
            "Failed to download SFTP file to temp | "
            f"path={remote_path} | "
            f"error={type(last_error).__name__} | "
            f"repr={repr(last_error)}"
        )
        remove_temp_file(temp_path)
        raise


def stream_sftp_file_to_s3_gzip(
    remote_path: str,
    s3_key: str,
    context: AssetExecutionContext,
    *,
    transfer_resources: SftpTransferResources,
    retry_config: TransferRetryConfig,
) -> bool:
    """Download a file from SFTP, gzip-compress it, and upload it to S3.

    Returns True on success, False on failure.
    """
    temp_path: Optional[str] = None
    compressed_path: Optional[str] = None
    try:
        temp_path = download_sftp_file_to_temp(
            remote_path,
            context,
            sftp_client=transfer_resources.sftp_client,
            sftp_resource=transfer_resources.sftp_resource,
            retry_config=retry_config,
        )
        compressed_path = temp_path + ".gz"
        with open(temp_path, "rb") as f_in, gzip.open(
            compressed_path, "wb"
        ) as f_out:
            f_out.write(f_in.read())
        transfer_resources.s3_resource.get_client().upload_file(
            compressed_path,
            transfer_resources.bucket,
            s3_key,
        )
        return True
    except (OSError, paramiko.SSHException, ClientError) as exc:
        context.log.error(f"Upload error: {type(exc).__name__}: {exc}")
        return False
    finally:
        remove_temp_file(temp_path)
        remove_temp_file(compressed_path)


def upload_sftp_batch_to_s3(
    context: AssetExecutionContext,
    files: List[Any],
    *,
    transfer_resources: SftpTransferResources,
    retry_config: TransferRetryConfig,
    batch_config: SftpBatchUploadConfig,
) -> int:
    """Upload a batch of SFTP files to S3 as gzip-compressed objects.

    s3_key_fn(filename) -> s3_key  determines the destination S3 key per file.
    Returns the count of successfully uploaded files.

    Retries are done only for failed files so successful transfers are not
    repeated in the same run.
    """
    success_count = 0
    pending_files = list(files)
    total_files = len(pending_files)

    for batch_pass in range(1, _BATCH_RETRY_PASSES + 1):
        if not pending_files:
            break

        failed_files: list[Any] = []
        context.log.info(
            "SFTP batch upload pass "
            f"{batch_pass}/{_BATCH_RETRY_PASSES} | "
            f"pending={len(pending_files)}"
        )

        for file in pending_files:
            remote_path = f"{batch_config.sftp_folder}/{file.filename}"
            s3_key = batch_config.s3_key_fn(file.filename)
            if stream_sftp_file_to_s3_gzip(
                remote_path=remote_path,
                s3_key=s3_key,
                context=context,
                transfer_resources=transfer_resources,
                retry_config=retry_config,
            ):
                success_count += 1
            else:
                failed_files.append(file)

        pending_files = failed_files

    if pending_files:
        context.log.warning(
            "SFTP batch upload completed with remaining failures | "
            f"failed={len(pending_files)} | "
            f"attempted={total_files}"
        )

    return success_count
