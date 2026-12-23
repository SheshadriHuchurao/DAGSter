"""Reusable New Horizon raw-to-processed transformation stage functions."""

import csv
import gzip
import io
import os
import re
import tempfile
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterator, List, Tuple, cast

import pandas as pd

from dagster import AssetExecutionContext
from sharkninja.apac_supply_chain.resources.new_horizon_dates import (
    parse_history_start_date,
)
from sharkninja.apac_supply_chain.resources.utils import (
    clean_dataframe,
    get_processed_csv_files_from_s3,
    parse_bytes_to_dataframe,
)
from sharkninja.common.constants import BUCKET

_LOG = "New Horizon Framework |"
_DEFAULT_UNPIVOT_TARGET_ROWS_PER_BATCH = 500000
_LOGGED_MISSING_SELECTED_COLUMNS: set[tuple[str, tuple[str, ...]]] = set()
_CSV_DELIMITER_MAP: dict[str, str] = {
    ",": ",",
    "comma": ",",
    "csv": ",",
    "\t": "\t",
    "tab": "\t",
    "tsv": "\t",
    "pipe": "|",
    "|": "|",
    "semicolon": ";",
    ";": ";",
}


@dataclass(frozen=True)
class ProcessRunParams:
    """Context for one processed-stage execution."""

    run_type: str
    date_folder: str


@dataclass(frozen=True)
class ProcessStageParams:
    """Typed parameters for processed-stage orchestration."""

    context: AssetExecutionContext
    s3_resource: Any
    cfg: dict[str, Any]
    run: ProcessRunParams


def filter_configured_columns(
    df: "pd.DataFrame",
    context: AssetExecutionContext,
    cfg: dict[str, Any],
) -> "pd.DataFrame":
    """Keep only explicitly configured output columns when provided."""

    raw_selected_columns = cast(
        list[Any],
        cfg.get("selected_output_columns") or [],
    )
    selected_columns: list[str] = [str(col) for col in raw_selected_columns]
    if not selected_columns:
        return df

    available_columns = [col for col in selected_columns if col in df.columns]
    missing_columns = [
        col for col in selected_columns if col not in df.columns
    ]

    suppressed_missing_columns: set[str] = set(
        str(col)
        for col in (cfg.get("ignore_missing_selected_output_columns") or [])
    )
    if bool(cfg.get("unpivot_enabled", False)):
        # These columns are created only after unpivot.
        suppressed_missing_columns.update({"attribute", "value"})

    missing_for_log = [
        col for col in missing_columns if col not in suppressed_missing_columns
    ]

    fill_missing_selected_columns = bool(
        cfg.get("fill_missing_selected_output_columns", False)
    )
    if fill_missing_selected_columns and missing_columns:
        for col in missing_columns:
            df[col] = pd.NA
        available_columns = list(selected_columns)
        if missing_for_log:
            context.log.warning(
                f"{_LOG} [{cfg['config_name']}] Adding missing configured columns as NULL: "
                f"{missing_for_log[:20]}"
            )
        missing_for_log = []

    context.log.info(
        f"{_LOG} [{cfg['config_name']}] Applying selected output columns | "
        f"configured={len(selected_columns)} | available={len(available_columns)} | "
        f"missing={len(missing_for_log)}"
    )
    if missing_for_log:
        warning_key = (cfg["config_name"], tuple(sorted(missing_for_log)))
        if warning_key not in _LOGGED_MISSING_SELECTED_COLUMNS:
            _LOGGED_MISSING_SELECTED_COLUMNS.add(warning_key)
            context.log.warning(
                f"{_LOG} [{cfg['config_name']}] Missing configured columns: "
                f"{missing_for_log[:20]}"
            )
    if not available_columns:
        context.log.warning(
            f"{_LOG} [{cfg['config_name']}] No configured output columns found in source; "
            "writing cleaned dataframe unchanged"
        )
        return df
    return df.loc[:, available_columns]


def _iter_dataframe_chunks(
    df: "pd.DataFrame",
    *,
    chunk_size: int,
) -> Iterator[Tuple[int, "pd.DataFrame"]]:
    """Yield DataFrame chunks in source-row batches."""

    if chunk_size <= 0:
        chunk_size = len(df) or 1
    for start_idx in range(0, len(df), chunk_size):
        yield start_idx, df.iloc[start_idx : start_idx + chunk_size]


def parse_raw_bytes_to_dataframe(
    data: bytes,
    filename: str,
    context: AssetExecutionContext,
    cfg: dict[str, Any],
) -> "pd.DataFrame":
    """Parse raw bytes using config-scoped CSV and Excel parser settings."""

    csv_on_bad_lines = cfg.get("csv_on_bad_lines")
    csv_read_kwargs: dict[str, Any] = {}
    if csv_on_bad_lines:
        csv_read_kwargs["on_bad_lines"] = str(csv_on_bad_lines)
        context.log.warning(
            f"{_LOG} [{cfg['config_name']}] CSV parser configured with "
            f"on_bad_lines={csv_on_bad_lines} for {filename}"
        )

    delimiter = resolve_csv_delimiter(data, filename, context, cfg)
    if delimiter is not None:
        csv_read_kwargs["sep"] = delimiter

    excel_skiprows = cfg.get("excel_skiprows")
    excel_read_kwargs = (
        {"skiprows": int(excel_skiprows)}
        if excel_skiprows is not None
        else None
    )

    return parse_bytes_to_dataframe(
        data,
        filename,
        context,
        csv_read_kwargs=(csv_read_kwargs or None),
        excel_read_kwargs=excel_read_kwargs,
    )


def resolve_csv_delimiter(
    data: bytes,
    filename: str,
    context: AssetExecutionContext,
    cfg: dict[str, Any],
) -> str | None:
    """Resolve CSV delimiter from config. Returns None to keep pandas default."""

    resolved_delimiter: str | None = None
    raw_config_value = cfg.get("input_csv_delimiter", "")
    if raw_config_value == "\t":
        return "\t"

    raw_value = str(raw_config_value).strip().lower()
    if raw_value:
        if raw_value in _CSV_DELIMITER_MAP:
            resolved_delimiter = _CSV_DELIMITER_MAP[raw_value]
        elif raw_value == "auto":
            resolved_delimiter = _resolve_auto_csv_delimiter(
                data, filename, context, cfg
            )
        else:
            context.log.warning(
                (
                    f"{_LOG} [{cfg['config_name']}] "
                    f"Unsupported input_csv_delimiter='{raw_value}'; "
                    "using default comma parsing"
                )
            )

    return resolved_delimiter


def _resolve_auto_csv_delimiter(
    data: bytes,
    filename: str,
    context: AssetExecutionContext,
    cfg: dict[str, Any],
) -> str | None:
    """Auto-detect a delimiter from CSV text, including ZIP members."""

    sample_text = _get_csv_sample_text(data, filename)
    if not sample_text:
        return None

    resolved_delimiter: str | None = None
    sniffer = csv.Sniffer()
    try:
        sniffed = sniffer.sniff(sample_text, delimiters=",\t|;")
        candidate = sniffed.delimiter
        if candidate in {",", "\t", "|", ";"}:
            _log_detected_csv_delimiter(context, cfg, candidate)
            resolved_delimiter = candidate
    except csv.Error:
        first_non_empty_line = next(
            (line for line in sample_text.splitlines() if line.strip()),
            "",
        )
        if first_non_empty_line:
            candidates = [",", "\t", "|", ";"]
            counts = {d: first_non_empty_line.count(d) for d in candidates}
            candidate, count = max(counts.items(), key=lambda x: x[1])
            if count > 0:
                _log_detected_csv_delimiter(context, cfg, candidate)
                resolved_delimiter = candidate

    return resolved_delimiter


def _log_detected_csv_delimiter(
    context: AssetExecutionContext,
    cfg: dict[str, Any],
    delimiter: str,
) -> None:
    """Log the delimiter chosen during auto-detection."""

    display_name = "tab" if delimiter == "\t" else delimiter
    context.log.info(
        (
            f"{_LOG} [{cfg['config_name']}] Auto-detected CSV delimiter: "
            f"{display_name}"
        )
    )


def _get_csv_sample_text(data: bytes, filename: str) -> str:
    """Return a text sample for delimiter detection, including ZIP members."""

    file_lower = filename.lower()
    if file_lower.endswith(".zip"):
        try:
            with zipfile.ZipFile(io.BytesIO(data), "r") as archive:
                for member_name in archive.namelist():
                    member_lower = member_name.lower()
                    if member_lower.endswith((".csv", ".txt", ".tsv")):
                        with archive.open(member_name) as member_file:
                            return member_file.read(8192).decode(
                                "utf-8-sig", errors="ignore"
                            )
        except (OSError, zipfile.BadZipFile):
            return data.decode("utf-8-sig", errors="ignore")

    return data.decode("utf-8-sig", errors="ignore")


def _split_unpivot_columns(
    df: "pd.DataFrame",
    date_col_pattern: str,
) -> tuple[list[Any], list[Any]]:
    date_pattern = re.compile(date_col_pattern)
    value_cols = [
        col
        for col in df.columns.tolist()
        if date_pattern.match(str(col).strip())
    ]
    id_cols = [col for col in df.columns.tolist() if col not in value_cols]
    return id_cols, value_cols


def _write_unpivot_chunk(
    melted: "pd.DataFrame",
    tmp_path: str,
    wrote_header: bool,
) -> bool:
    melted.to_csv(
        tmp_path,
        mode="a" if wrote_header else "w",
        index=False,
        header=not wrote_header,
    )
    return True


def write_unpivoted_csv_batches(
    df: "pd.DataFrame",
    context: AssetExecutionContext,
    tmp_path: str,
    *,
    target_rows_per_batch: int,
    cfg: dict[str, Any] | None = None,
) -> int:
    """Write unpivoted DataFrame chunks to CSV without holding full melt in memory."""

    date_col_pattern = r"^\d{1,2}_\d{1,2}_\d{2,4}$"
    id_cols, value_cols = _split_unpivot_columns(df, date_col_pattern)
    if not value_cols:
        if cfg is not None:
            df = filter_configured_columns(df, context, cfg)
        df.to_csv(tmp_path, index=False)
        return 0

    source_batch_size = max(
        1,
        min(len(df), target_rows_per_batch // max(1, len(value_cols))),
    )
    context.log.info(
        f"{_LOG} Chunked unpivot write | "
        f"value_cols={len(value_cols)} | source_batch_size={source_batch_size} | "
        f"target_rows_per_batch={target_rows_per_batch}"
    )

    written_rows = 0
    wrote_header = False
    for chunk_idx, (_, chunk_df) in enumerate(
        _iter_dataframe_chunks(df, chunk_size=source_batch_size)
    ):
        melted = pd.melt(
            chunk_df,
            id_vars=id_cols,
            value_vars=value_cols,
            var_name="attribute",
            value_name="value",
        )
        if cfg is not None:
            melted = filter_configured_columns(melted, context, cfg)
        wrote_header = _write_unpivot_chunk(melted, tmp_path, wrote_header)
        written_rows += len(melted)
        context.log.info(
            f"{_LOG} Unpivot chunk {chunk_idx + 1} | "
            f"source_rows={len(chunk_df)} | output_rows={len(melted)}"
        )
        del melted
    return written_rows


def _resolve_processed_paths(
    cfg: dict[str, Any],
    run: ProcessRunParams,
) -> tuple[str, str, str]:
    raw_s3_date_path = (
        f"{cfg[run.run_type + '_raw_s3_base_path']}/{run.date_folder}"
    )
    processed_s3_base_path = cfg[run.run_type + "_s3_base_path"]
    processed_s3_date_path = f"{processed_s3_base_path}/{run.date_folder}"
    history_dedupe_scope = str(cfg.get("history_dedupe_scope", "year"))
    processed_lookup_path = processed_s3_date_path
    if run.run_type == "history" and history_dedupe_scope == "all":
        processed_lookup_path = processed_s3_base_path
    return raw_s3_date_path, processed_s3_date_path, processed_lookup_path


def _list_raw_gz_keys(
    s3_client: Any, raw_s3_date_path: str
) -> List[Tuple[str, Any]]:
    raw_keys: List[Tuple[str, Any]] = []
    for page in s3_client.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET,
        Prefix=f"{raw_s3_date_path}/",
    ):
        raw_keys.extend(
            (obj["Key"], obj.get("LastModified"))
            for obj in page.get("Contents", [])
            if obj["Key"].endswith(".gz")
        )
    return raw_keys


def _filter_history_start_date_raw_keys(
    context: AssetExecutionContext,
    cfg: dict[str, Any],
    run: ProcessRunParams,
    raw_key_items: List[Tuple[str, Any]],
) -> List[Tuple[str, Any]]:
    if run.run_type != "history":
        return raw_key_items

    start_date = parse_history_start_date(cfg.get("history_start_date"))
    if start_date is None:
        return raw_key_items

    eligible_items: List[Tuple[str, Any]] = []
    for raw_key, last_modified in raw_key_items:
        if not isinstance(last_modified, datetime):
            # Keep files when metadata is unavailable to avoid accidental drops.
            eligible_items.append((raw_key, last_modified))
            continue
        last_modified_utc = (
            last_modified.astimezone(timezone.utc)
            if last_modified.tzinfo is not None
            else last_modified.replace(tzinfo=timezone.utc)
        )
        if last_modified_utc.date() >= start_date:
            eligible_items.append((raw_key, last_modified))

    context.log.info(
        f"{_LOG} [{cfg['config_name']}] Eligible raw files by history_start_date: "
        f"{len(eligible_items)}/{len(raw_key_items)} "
        f"(history_start_date={start_date.isoformat()})"
    )
    return eligible_items


def _pending_raw_keys(
    raw_keys: List[str],
    processed_files: set[str],
) -> List[str]:
    pending: List[str] = []
    for raw_key in raw_keys:
        gz_name = raw_key.split("/")[-1]
        base_name = gz_name[:-3] if gz_name.endswith(".gz") else gz_name
        csv_filename = f"{os.path.splitext(base_name)[0]}.csv"
        if csv_filename not in processed_files:
            pending.append(raw_key)
    return pending


def _upload_dataframe_csv(
    s3_client: Any,
    df: "pd.DataFrame",
    target_key: str,
) -> None:
    csv_bytes = io.BytesIO(df.to_csv(index=False).encode())
    s3_client.put_object(
        Bucket=BUCKET,
        Key=target_key,
        Body=csv_bytes.getvalue(),
        ContentType="text/csv",
    )


def _upload_unpivoted_dataframe(
    params: ProcessStageParams,
    df: "pd.DataFrame",
    target_key: str,
    target_rows_per_batch: int,
) -> None:
    s3_client = params.s3_resource.get_client()
    tmp_fd, tmp_path = tempfile.mkstemp(prefix="nh_unpivot_", suffix=".csv")
    os.close(tmp_fd)
    try:
        write_unpivoted_csv_batches(
            df,
            params.context,
            tmp_path,
            target_rows_per_batch=target_rows_per_batch,
            cfg=params.cfg,
        )
        s3_client.upload_file(tmp_path, BUCKET, target_key)
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)


def process_one_raw_file(
    params: ProcessStageParams,
    raw_key: str,
    processed_s3_date_path: str,
    should_unpivot: bool,
    target_rows_per_batch: int,
) -> None:
    """Process one raw gzip file and upload its processed CSV output."""

    s3_client = params.s3_resource.get_client()
    cfg = params.cfg
    gz_name = raw_key.split("/")[-1]
    base_name = gz_name[:-3] if gz_name.endswith(".gz") else gz_name
    csv_filename = f"{os.path.splitext(base_name)[0]}.csv"
    obj = s3_client.get_object(Bucket=BUCKET, Key=raw_key)
    try:
        decompressed = gzip.GzipFile(fileobj=obj["Body"]).read()
    finally:
        obj["Body"].close()

    df = parse_raw_bytes_to_dataframe(
        decompressed,
        base_name,
        params.context,
        cfg,
    )
    if df.empty:
        return

    df = clean_dataframe(df, csv_filename)
    target_key = f"{processed_s3_date_path}/{csv_filename}"
    if not should_unpivot:
        df = filter_configured_columns(df, params.context, cfg)
        _upload_dataframe_csv(s3_client, df, target_key)
        return

    try:
        _upload_unpivoted_dataframe(
            params,
            df,
            target_key,
            target_rows_per_batch,
        )
    except MemoryError:
        params.context.log.warning(
            f"{_LOG} [{cfg['config_name']}] MemoryError during unpivot for {csv_filename}; "
            "falling back to batched unpivot upload"
        )
        batch_rows = int(
            cfg.get(
                "unpivot_batch_size_rows", max(1, target_rows_per_batch // 2)
            )
        )
        params.context.log.warning(
            f"{_LOG} [{cfg['config_name']}] Using fallback batched unpivot | "
            f"source_batch_rows={batch_rows}"
        )
        _upload_unpivoted_dataframe(
            params,
            df,
            target_key,
            batch_rows,
        )


def get_pending_raw_keys(
    params: ProcessStageParams,
    raw_s3_date_path: str,
    processed_lookup_path: str,
) -> tuple[bool, bool, list[str]]:
    """Return raw-availability, full-refresh flag, and pending raw keys."""

    raw_key_items = _list_raw_gz_keys(
        params.s3_resource.get_client(),
        raw_s3_date_path,
    )
    if raw_key_items and isinstance(raw_key_items[0], str):
        raw_key_items = [(cast(str, key), None) for key in raw_key_items]

    raw_key_items = _filter_history_start_date_raw_keys(
        params.context,
        params.cfg,
        params.run,
        cast(List[Tuple[str, Any]], raw_key_items),
    )
    raw_keys = [raw_key for raw_key, _ in raw_key_items]
    if not raw_keys:
        return False, False, []

    full_refresh = bool(params.cfg.get("full_refresh", False))
    processed_files: set[str] = (
        set()
        if full_refresh
        else get_processed_csv_files_from_s3(
            params.s3_resource,
            params.context,
            processed_lookup_path,
        )
    )
    return True, full_refresh, _pending_raw_keys(raw_keys, processed_files)


def limit_history_pending_raw_keys(
    context: AssetExecutionContext,
    cfg: dict[str, Any],
    run: ProcessRunParams,
    full_refresh: bool,
    pending_raw_keys: list[str],
) -> list[str]:
    """Apply history per-run file limits for both incremental and full refresh history loads."""

    if run.run_type != "history":
        return pending_raw_keys

    max_files_per_run = int(cfg.get("history_max_files_per_run", 200))
    pending_raw_keys = sorted(pending_raw_keys)
    if 0 < max_files_per_run < len(pending_raw_keys):
        refresh_label = "full refresh" if full_refresh else "incremental"
        context.log.info(
            f"{_LOG} [{cfg['config_name']}] Limiting history raw->processed ({refresh_label}) to "
            f"{max_files_per_run}/{len(pending_raw_keys)} file(s) this run"
        )
        return pending_raw_keys[:max_files_per_run]
    return pending_raw_keys


def run_raw_to_processed_stage(
    params: ProcessStageParams,
) -> None:
    """Run New Horizon raw-to-processed conversion for one config."""

    cfg = params.cfg
    run = params.run
    config_name = cfg["config_name"]
    raw_s3_date_path, processed_s3_date_path, processed_lookup_path = (
        _resolve_processed_paths(cfg, run)
    )
    params.context.log.info(
        f"{_LOG} [{config_name}] raw -> processed ({run.run_type})"
    )
    params.context.log.info(
        f"{_LOG} [{config_name}] raw->processed paths | raw_prefix={raw_s3_date_path} "
        f"| processed_write_prefix={processed_s3_date_path} "
        f"| processed_lookup_prefix={processed_lookup_path}"
    )

    has_raw_files, full_refresh, pending_raw_keys = get_pending_raw_keys(
        params,
        raw_s3_date_path,
        processed_lookup_path,
    )

    if not has_raw_files:
        params.context.log.info(f"{_LOG} [{config_name}] No raw files found")
        return

    if not pending_raw_keys:
        params.context.log.info(
            f"{_LOG} [{config_name}] No new raw files to process"
        )
        return

    should_unpivot = bool(cfg.get("unpivot_enabled", True))
    target_rows_per_batch = int(
        cfg.get(
            "unpivot_target_rows_per_batch",
            _DEFAULT_UNPIVOT_TARGET_ROWS_PER_BATCH,
        )
    )

    pending_raw_keys = limit_history_pending_raw_keys(
        params.context,
        cfg,
        run,
        full_refresh,
        pending_raw_keys,
    )

    for raw_key in pending_raw_keys:
        try:
            process_one_raw_file(
                params,
                raw_key,
                processed_s3_date_path,
                should_unpivot,
                target_rows_per_batch,
            )
        except (
            OSError,
            KeyError,
            ValueError,
            TypeError,
            RuntimeError,
            gzip.BadGzipFile,
            pd.errors.ParserError,
        ) as exc:
            params.context.log.error(
                f"{_LOG} [{config_name}] Failed to process {raw_key}: "
                f"{type(exc).__name__} | repr={repr(exc)}"
            )
