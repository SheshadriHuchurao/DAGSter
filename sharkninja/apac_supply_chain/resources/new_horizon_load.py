"""Reusable New Horizon processed-to-Snowflake load stage functions."""

import csv
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from dagster import AssetExecutionContext
from sharkninja.apac_supply_chain import constants
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
)
from sharkninja.apac_supply_chain.resources.etl import (
    get_loaded_files_from_snowflake,
)
from sharkninja.apac_supply_chain.resources.new_horizon_dates import (
    parse_history_start_date,
)
from sharkninja.apac_supply_chain.resources.utils import (
    get_s3_csv_files_with_timestamps,
    set_database_and_schema,
)
from sharkninja.common.constants import BUCKET

SnowflakeDatabaseError: type[Exception]
SnowflakeProgrammingError: type[Exception]

try:
    from snowflake.connector.errors import (
        DatabaseError as _ImportedSnowflakeDatabaseError,
    )
    from snowflake.connector.errors import (
        ProgrammingError as _ImportedSnowflakeProgrammingError,
    )
except ModuleNotFoundError:

    class _FallbackSnowflakeDatabaseError(Exception):
        """Fallback when Snowflake package is unavailable in local lint env."""

    class _FallbackSnowflakeProgrammingError(Exception):
        """Fallback when Snowflake package is unavailable in local lint env."""

    SnowflakeDatabaseError = _FallbackSnowflakeDatabaseError
    SnowflakeProgrammingError = _FallbackSnowflakeProgrammingError
else:
    SnowflakeDatabaseError = _ImportedSnowflakeDatabaseError
    SnowflakeProgrammingError = _ImportedSnowflakeProgrammingError

# Backward-compatible aliases used by existing tests.
DatabaseError = SnowflakeDatabaseError
ProgrammingError = SnowflakeProgrammingError


_LOG = "New Horizon Framework |"


@dataclass
class PrefixLoadParams:
    """Parameters used for grouped Snowflake loading by filename prefix."""

    context: AssetExecutionContext
    connection: Any
    s3_resource: Any
    s3_base_path: str
    stage_name: str
    stage_relative_prefix: str
    table_name_fn: Callable[[str], str]


@dataclass(frozen=True)
class LoadRunParams:
    """Context for one load-stage execution."""

    run_type: str
    date_folder: str


@dataclass
class LoadStageParams:
    """Typed parameters for load-stage orchestration."""

    context: AssetExecutionContext
    s3_resource: Any
    snowflake: Any
    cfg: dict[str, Any]
    run: LoadRunParams


def table_exists(connection: Any, table_name: str) -> bool:
    """Return True when the Snowflake table exists, else False."""

    cursor = connection.cursor()
    try:
        cursor.execute(f"DESCRIBE TABLE {table_name}")
        return True
    except (SnowflakeDatabaseError, SnowflakeProgrammingError):
        return False
    finally:
        cursor.close()


def file_group_key(file_name: str) -> str:
    """Extract a normalized group key from an input file name."""

    stem = os.path.splitext(os.path.basename(file_name))[0].lower()
    tokens = [t for t in re.split(r"[^a-z0-9]+", stem) if t]
    return tokens[0] if tokens else stem


def create_or_replace_stage(
    context: AssetExecutionContext,
    connection: Any,
    s3_resource: Any,
    stage_name: str,
    s3_path: str,
) -> None:
    """Create or replace the Snowflake stage that points to the S3 path."""

    key_id = s3_resource.aws_access_key_id
    secret_key = s3_resource.aws_secret_access_key
    if not key_id or not secret_key:
        raise RuntimeError("AWS credentials are required to create stage")

    context.log.info(
        f"{_LOG} Creating stage {stage_name} for s3://{BUCKET}/{s3_path}/"
    )
    stage_sql = (
        f"CREATE OR REPLACE STAGE {stage_name} URL = 's3://{BUCKET}/{s3_path}/' "
        f"CREDENTIALS = (AWS_KEY_ID = '{str(key_id).replace(chr(39), chr(39) * 2)}' "
        f"AWS_SECRET_KEY = '{str(secret_key).replace(chr(39), chr(39) * 2)}');"
    )
    cursor = connection.cursor()
    try:
        cursor.execute(stage_sql)
    finally:
        cursor.close()


def create_nh_file_format(
    context: AssetExecutionContext, connection: Any
) -> None:
    """Create the New Horizon COPY file format.

    Disable the backslash escape so that a backslash loads as text.
    """

    format_sql = (
        f"CREATE OR REPLACE FILE FORMAT {constants.NH_SKIP_HEADER_FILE_FORMAT} "
        "TYPE = CSV SKIP_HEADER = 1 TRIM_SPACE = TRUE "
        "FIELD_OPTIONALLY_ENCLOSED_BY = '\"' NULL_IF = ('', 'NULL') "
        "ESCAPE_UNENCLOSED_FIELD = NONE;"
    )
    context.log.info(
        f"{_LOG} Creating file format {constants.NH_SKIP_HEADER_FILE_FORMAT}"
    )
    cursor = connection.cursor()
    try:
        cursor.execute(format_sql)
    finally:
        cursor.close()


def full_table_name(table_name: str) -> str:
    """Return the table name with its database and schema, for the logs."""

    return f"{APAC_SNOWFLAKE_DATABASE}.{APAC_SNOWFLAKE_SCHEMA}.{table_name}"


def read_s3_csv_header_columns(s3_resource: Any, s3_key: str) -> list[str]:
    """Read and normalize header columns from a CSV object in S3."""

    obj = s3_resource.get_client().get_object(Bucket=BUCKET, Key=s3_key)
    try:
        raw_header = obj["Body"].readline()
    finally:
        obj["Body"].close()

    if not raw_header:
        return []
    header_line = raw_header.decode("utf-8-sig").rstrip("\r\n")
    return [
        col.strip()
        for col in next(csv.reader([header_line]))
        if str(col).strip()
    ]


def create_table_from_s3_csv_header(
    context: AssetExecutionContext,
    connection: Any,
    s3_resource: Any,
    table_name: str,
    s3_key: str,
) -> None:
    """Create or replace a table using column names parsed from an S3 CSV."""

    context.log.info(
        f"{_LOG} Creating table from CSV header "
        f"| table={full_table_name(table_name)} "
        f"| s3_key=s3://{BUCKET}/{s3_key}"
    )
    columns = read_s3_csv_header_columns(s3_resource, s3_key)
    if not columns:
        raise RuntimeError(
            f"No CSV columns found in header for s3://{BUCKET}/{s3_key}"
        )

    column_defs = [
        (
            '"_loaded_at" TIMESTAMP_TZ NOT NULL'
            if col.casefold() == "_loaded_at"
            else f'"{col.replace(chr(34), chr(34) + chr(34))}" VARCHAR'
        )
        for col in columns
    ]
    create_stmt = (
        f"CREATE OR REPLACE TABLE {table_name} ({', '.join(column_defs)});"
    )
    cursor = connection.cursor()
    try:
        cursor.execute(create_stmt)
    finally:
        cursor.close()


def get_table_columns(connection: Any, table_name: str) -> list[str]:
    """Return ordered column names from DESCRIBE TABLE output."""

    cursor = connection.cursor()
    try:
        cursor.execute(f"DESCRIBE TABLE {table_name}")
        return [str(row[0]) for row in cursor.fetchall()]
    finally:
        cursor.close()


def log_column_mismatch_diagnostics(
    context: AssetExecutionContext,
    connection: Any,
    s3_resource: Any | None,
    table_name: str,
    s3_key: str | None,
) -> None:
    """Log table-vs-file column mismatch diagnostics for COPY failures."""

    if s3_resource is None or not s3_key:
        return

    try:
        table_columns = get_table_columns(connection, table_name)
        file_columns = read_s3_csv_header_columns(s3_resource, s3_key)
    except (
        OSError,
        RuntimeError,
        ValueError,
        TypeError,
        KeyError,
    ) as diag_exc:
        context.log.warning(
            f"{_LOG} Unable to inspect column mismatch for {table_name}: "
            f"{diag_exc}"
        )
        return

    table_lookup = {col.upper(): col for col in table_columns}
    file_lookup = {col.upper(): col for col in file_columns}
    extra = [
        col for key, col in file_lookup.items() if key not in table_lookup
    ]
    missing = [
        col for key, col in table_lookup.items() if key not in file_lookup
    ]
    mismatches = [
        (idx + 1, table_col, file_col)
        for idx, (table_col, file_col) in enumerate(
            zip(table_columns, file_columns)
        )
        if table_col.upper() != file_col.upper()
    ]
    context.log.error(
        f"{_LOG} Column mismatch | table={table_name} | s3={BUCKET}/{s3_key} "
        f"| extra={extra[:5]} | missing={missing[:5]} "
        f"| pos_mismatch={mismatches[:5]}"
    )


def copy_into_table(copy_params: dict[str, Any]) -> list[Any]:
    """Execute COPY INTO and re-raise Snowflake errors after logging."""

    force_clause = "\n    FORCE = TRUE" if copy_params.get("force") else ""
    copy_into_sql = f"""
    COPY INTO {str(copy_params['table_name']).upper()}
    FROM '{copy_params['full_stage_path']}'
    FILE_FORMAT = (FORMAT_NAME = '{copy_params['file_format_name_skip']}'){force_clause};
    """
    connection = copy_params["connection"]
    cursor = connection.cursor()
    try:
        cursor.execute(copy_into_sql)
        return cursor.fetchall()
    except (SnowflakeProgrammingError, SnowflakeDatabaseError) as exc:
        context = copy_params["context"]
        table_name = str(copy_params["table_name"])
        context.log.error(
            f"{_LOG} Error loading data into '{table_name}': {exc}"
        )
        if "Number of columns in file" in str(exc):
            log_column_mismatch_diagnostics(
                context,
                connection,
                copy_params.get("s3_resource"),
                table_name,
                copy_params.get("s3_key"),
            )
        raise
    finally:
        cursor.close()


def summarize_copy_results(copy_results: Any) -> tuple[bool, int, str]:
    """Summarize Snowflake COPY INTO results.

    Returns a tuple of:
        - is_skipped: True when all file statuses are SKIPPED
        - total_rows_loaded: sum of rows_loaded across returned rows
        - status_text: comma-separated distinct statuses for logging
    """

    if not copy_results:
        return False, 0, "UNKNOWN"

    statuses: list[str] = []
    total_rows_loaded = 0
    for row in copy_results:
        status = ""
        rows_loaded = 0
        if isinstance(row, dict):
            status = str(row.get("status", ""))
            rows_loaded = int(row.get("rows_loaded") or 0)
        elif isinstance(row, (tuple, list)):
            # Snowflake COPY INTO result order includes:
            # file, status, rows_parsed, rows_loaded, ...
            status = str(row[1]) if len(row) > 1 else ""
            rows_loaded = (
                int(row[3]) if len(row) > 3 and row[3] is not None else 0
            )

        if status:
            statuses.append(status.upper())
        total_rows_loaded += rows_loaded

    unique_statuses = sorted(set(statuses))
    is_skipped = bool(unique_statuses) and all(
        st == "SKIPPED" for st in unique_statuses
    )
    status_text = ",".join(unique_statuses) if unique_statuses else "UNKNOWN"
    return is_skipped, total_rows_loaded, status_text


def _filter_history_start_date_files(
    context: AssetExecutionContext,
    config_name: str,
    run_type: str,
    history_start_date: Any,
    s3_file_data: list[tuple[str, Any]],
) -> list[tuple[str, Any]]:
    if run_type != "history":
        return s3_file_data

    start_date = parse_history_start_date(history_start_date)
    if start_date is None:
        return s3_file_data

    filename_date_patterns = (
        re.compile(r"(20\d{2})(\d{2})(\d{2})"),
        re.compile(r"(20\d{2})-(\d{2})-(\d{2})"),
    )

    def _extract_filename_date(s3_file_path: str) -> Any:
        file_name = os.path.basename(s3_file_path)
        for pattern in filename_date_patterns:
            match = pattern.search(file_name)
            if match:
                try:
                    year, month, day = match.groups()
                    return datetime(
                        year=int(year),
                        month=int(month),
                        day=int(day),
                    ).date()
                except ValueError:
                    return None
        return None

    eligible_files: list[tuple[str, Any]] = []
    for s3_file_path, last_modified in s3_file_data:
        filename_date = _extract_filename_date(s3_file_path)
        if filename_date is not None:
            if filename_date >= start_date:
                eligible_files.append((s3_file_path, last_modified))
            continue

        if not isinstance(last_modified, datetime):
            # Keep files when metadata is unavailable to avoid accidental drops.
            eligible_files.append((s3_file_path, last_modified))
            continue

        last_modified_utc = (
            last_modified.astimezone(timezone.utc)
            if last_modified.tzinfo is not None
            else last_modified.replace(tzinfo=timezone.utc)
        )
        if last_modified_utc.date() >= start_date:
            eligible_files.append((s3_file_path, last_modified))

    context.log.info(
        f"{_LOG} [{config_name}] Eligible processed files by history_start_date: "
        f"{len(eligible_files)}/{len(s3_file_data)} "
        f"(history_start_date={start_date.isoformat()})"
    )
    return eligible_files


def group_s3_files(
    s3_file_data: list[tuple[str, Any]],
) -> dict[str, list[tuple[str, Any]]]:
    """Group S3 files by normalized filename prefix key."""

    groups: dict[str, list[tuple[str, Any]]] = {}
    for s3_file_path, last_modified in s3_file_data:
        key = file_group_key(s3_file_path)
        groups.setdefault(key, []).append((s3_file_path, last_modified))
    return groups


def select_group_files(
    params: PrefixLoadParams,
    table_name: str,
    group_files: list[tuple[str, Any]],
    run_type: str,
    full_refresh: bool,
) -> list[tuple[str, Any]]:
    """Select files to load for one group based on run mode and history state."""

    if run_type == "daily":
        # Select the file with the latest timestamp, treating None as earliest date
        latest_file = max(group_files, key=lambda it: it[1] or datetime.min)
        params.context.log.info(
            f"{_LOG} Daily latest selection for {table_name} | "
            f"group_files={len(group_files)} | "
            f"selected_file={latest_file[0]} | last_modified={latest_file[1]}"
        )
        return [latest_file]
    if full_refresh:
        return list(group_files)

    loaded_files = get_loaded_files_from_snowflake(
        params.context,
        params.connection,
        APAC_SNOWFLAKE_DATABASE,
        APAC_SNOWFLAKE_SCHEMA,
        table_name,
    )
    loaded_file_names = {
        os.path.basename(f).lower()
        for f in loaded_files
        if isinstance(f, str) and f
    }
    return [
        (p, m)
        for p, m in group_files
        if os.path.basename(p).lower() not in loaded_file_names
    ]


def copy_selected_files(
    params: PrefixLoadParams,
    table_name: str,
    selected_files: list[tuple[str, Any]],
    run_type: str,
    full_refresh: bool,
) -> int:
    """COPY selected files for one table and return loaded file count."""

    pfx = params.stage_relative_prefix
    first_file = min(selected_files, key=lambda it: it[1] or datetime.max)[0]
    if (
        run_type == "daily"
        or full_refresh
        or not table_exists(params.connection, table_name)
    ):
        create_table_from_s3_csv_header(
            params.context,
            params.connection,
            params.s3_resource,
            table_name,
            f"{params.s3_base_path.rstrip('/')}/{first_file}",
        )

    loaded_count = 0
    for s3_file_path, _ in sorted(
        selected_files, key=lambda it: (it[1] is None, it[1] or datetime.min)
    ):
        copy_start = time.time()
        stage_path = (
            f"@{params.stage_name}/{pfx}/{s3_file_path}"
            if pfx
            else f"@{params.stage_name}/{s3_file_path}"
        )
        copy_results = copy_into_table(
            {
                "context": params.context,
                "connection": params.connection,
                "table_name": table_name,
                "full_stage_path": stage_path,
                "file_format_name_skip": constants.NH_SKIP_HEADER_FILE_FORMAT,
                "force": (run_type == "history" and full_refresh),
                "s3_resource": params.s3_resource,
                "s3_key": f"{params.s3_base_path.rstrip('/')}/{s3_file_path}",
            }
        )
        is_skipped, rows_loaded, status_text = summarize_copy_results(
            copy_results
        )
        if is_skipped:
            params.context.log.warning(
                f"{_LOG} Skipped {s3_file_path} for {full_table_name(table_name)} "
                f"(status={status_text}) in {time.time() - copy_start:.1f}s"
            )
            continue
        params.context.log.info(
            f"{_LOG} Copied {s3_file_path} into {full_table_name(table_name)} "
            f"(status={status_text}, rows_loaded={rows_loaded}) "
            f"in {time.time() - copy_start:.1f}s"
        )
        loaded_count += 1
    return loaded_count


def load_prefix_groups(
    params: PrefixLoadParams,
    cfg: dict[str, Any],
    run_type: str = "daily",
    full_refresh: bool = False,
) -> int:
    """Load grouped files for all prefixes and return total loaded count."""

    config_name = str(cfg.get("config_name", "unknown"))
    history_start_date = cfg.get("history_start_date")

    s3_file_data = get_s3_csv_files_with_timestamps(
        params.s3_resource, params.s3_base_path
    )
    s3_file_data = _filter_history_start_date_files(
        params.context,
        config_name,
        run_type,
        history_start_date,
        s3_file_data,
    )
    if not s3_file_data:
        params.context.log.info(f"{_LOG} No files in S3")
        return 0

    groups = group_s3_files(s3_file_data)

    total_loaded = 0
    for prefix_key, group_files in sorted(groups.items()):
        table_name = params.table_name_fn(prefix_key)
        selected_files = select_group_files(
            params,
            table_name,
            group_files,
            run_type,
            full_refresh,
        )
        if not selected_files:
            continue
        total_loaded += copy_selected_files(
            params,
            table_name,
            selected_files,
            run_type,
            full_refresh,
        )
    return total_loaded


def run_s3_to_snowflake_stage(
    params: LoadStageParams,
) -> None:
    """Run New Horizon processed-to-Snowflake load for one config."""

    cfg = params.cfg
    run = params.run
    config_name = cfg["config_name"]
    table_name_prefix = cfg["table_name_prefix"]
    stage_name = cfg[run.run_type + "_stage_name"]
    s3_base_path = cfg[run.run_type + "_s3_base_path"]
    suffix = run.run_type.upper()

    def table_name_fn(prefix_key: str) -> str:
        return f"{table_name_prefix.upper()}_{prefix_key.upper()}_{suffix}"

    params.context.log.info(
        f"{_LOG} [{config_name}] S3 -> Snowflake ({run.run_type}) | date_folder={run.date_folder}"
    )
    params.context.log.info(
        f"{_LOG} [{config_name}] Snowflake load paths | stage={stage_name} "
        f"| s3_base={s3_base_path} | load_prefix={s3_base_path}/{run.date_folder}"
    )

    with params.snowflake.get_connection() as connection:
        statement_timeout_seconds = int(
            cfg.get("snowflake_statement_timeout_seconds", 1800)
        )
        timeout_cursor = connection.cursor()
        try:
            timeout_cursor.execute(
                "ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = %s",
                (statement_timeout_seconds,),
            )
        finally:
            timeout_cursor.close()

        params.context.log.info(
            f"{_LOG} [{config_name}] Snowflake statement timeout set to "
            f"{statement_timeout_seconds}s"
        )
        set_database_and_schema(
            connection,
            params.context.log,
            APAC_SNOWFLAKE_DATABASE,
            APAC_SNOWFLAKE_SCHEMA,
        )
        create_or_replace_stage(
            params.context,
            connection,
            params.s3_resource,
            stage_name,
            s3_base_path,
        )
        create_nh_file_format(params.context, connection)
        total = load_prefix_groups(
            PrefixLoadParams(
                context=params.context,
                connection=connection,
                s3_resource=params.s3_resource,
                s3_base_path=f"{s3_base_path}/{run.date_folder}",
                stage_name=stage_name,
                stage_relative_prefix=run.date_folder,
                table_name_fn=table_name_fn,
            ),
            cfg=cfg,
            run_type=run.run_type,
            full_refresh=(
                run.run_type == "history"
                and bool(cfg.get("full_refresh", False))
            ),
        )

    params.context.log.info(
        f"{_LOG} [{config_name}] Load complete: {total} file(s)"
    )
