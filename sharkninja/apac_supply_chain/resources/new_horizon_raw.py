"""Reusable New Horizon source-to-S3 raw stage functions."""

import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Set

from dagster import AssetExecutionContext
from sharkninja.apac_supply_chain.resources.etl import (
    SftpBatchUploadConfig,
    SftpTransferResources,
    TransferRetryConfig,
    ensure_sftp_keepalive,
    get_sftp_files,
    upload_sftp_batch_to_s3,
)
from sharkninja.apac_supply_chain.resources.new_horizon_dates import (
    parse_allowed_weekdays,
    parse_history_start_date,
)
from sharkninja.apac_supply_chain.resources.utils import sanitize_name
from sharkninja.common import sftp
from sharkninja.common.constants import BUCKET

_LOG = "New Horizon Framework |"


@dataclass(frozen=True)
class RawRunParams:
    """Context for one raw-stage execution."""

    run_type: str
    date_folder: str


@dataclass(frozen=True)
class RawStageParams:
    """Typed parameters for raw-stage orchestration."""

    context: AssetExecutionContext
    s3_resource: Any
    sftp_resource: sftp.Resource
    cfg: dict[str, Any]
    run: RawRunParams


def _get_uploaded_raw_gz_names(
    context: AssetExecutionContext,
    s3_resource: Any,
    dedupe_prefix: str,
) -> Set[str]:
    """Return already uploaded raw gz filenames under the dedupe prefix."""

    already_uploaded: Set[str] = set()
    try:
        s3_paginator = s3_resource.get_client().get_paginator(
            "list_objects_v2"
        )
        for page in s3_paginator.paginate(
            Bucket=BUCKET, Prefix=f"{dedupe_prefix}/"
        ):
            already_uploaded.update(
                obj["Key"].split("/")[-1]
                for obj in page.get("Contents", [])
                if obj["Key"].endswith(".gz")
            )
    except (OSError, RuntimeError, KeyError, TypeError, ValueError) as exc:
        context.log.warning(f"{_LOG} Error scanning raw S3: {exc}")
    return already_uploaded


def _resolve_settings(params: RawStageParams) -> dict[str, Any]:
    cfg = params.cfg
    run_type = params.run.run_type
    date_folder = params.run.date_folder
    full_refresh = bool(cfg.get("full_refresh", False))
    # full_refresh is intended for history backfills only.
    effective_full_refresh = run_type == "history" and full_refresh
    raw_s3_base_path = str(cfg[run_type + "_raw_s3_base_path"])
    raw_s3_date_path = f"{raw_s3_base_path}/{date_folder}"
    history_dedupe_scope = str(cfg.get("history_dedupe_scope", "year"))
    history_start_date = parse_history_start_date(
        cfg.get("history_start_date")
    )
    allowed_weekdays = (
        parse_allowed_weekdays(
            cfg.get("history_and_incremental_allowed_weekdays")
        )
        if run_type == "history"
        else None
    )
    dedupe_prefix = (
        raw_s3_base_path
        if (run_type == "history" and history_dedupe_scope == "all")
        else raw_s3_date_path
    )
    return {
        "config_name": str(cfg["config_name"]),
        "run_type": run_type,
        "sftp_folder": str(cfg["sftp_folder"]),
        "full_refresh": effective_full_refresh,
        "latest_batch_only": run_type == "daily",
        "raw_s3_date_path": raw_s3_date_path,
        "dedupe_prefix": dedupe_prefix,
        "chunk_size": int(cfg.get("download_chunk_size", 1048576)),
        "max_retries": int(cfg.get("download_max_retries", 5)),
        "keepalive_interval": int(cfg.get("sftp_keepalive_interval", 30)),
        "sftp_timeout": int(cfg.get("sftp_timeout", 300)),
        "min_file_age_seconds": int(cfg.get("min_file_age_seconds", 0)),
        "history_start_date": history_start_date,
        "allowed_weekdays": allowed_weekdays,
    }


def _filter_history_start_date(
    context: AssetExecutionContext,
    settings: dict[str, Any],
    files: list[Any],
) -> list[Any]:
    if settings["run_type"] != "history":
        return files
    start_date = settings.get("history_start_date")
    if start_date is None:
        return files

    eligible_files = [
        f
        for f in files
        if datetime.fromtimestamp(
            float(getattr(f, "st_mtime", 0) or 0),
            tz=timezone.utc,
        ).date()
        >= start_date
    ]
    context.log.info(
        f"{_LOG} [{settings['config_name']}] Eligible by history_start_date: "
        f"{len(eligible_files)}/{len(files)} "
        f"(history_start_date={start_date.isoformat()})"
    )
    return eligible_files


def _log_stage_identity(
    context: AssetExecutionContext,
    sftp_resource: sftp.Resource,
    settings: dict[str, Any],
    run_type: str,
) -> None:
    context.log.info(
        f"{_LOG} [{settings['config_name']}] SFTP -> S3 raw ({run_type}) | "
        f"folder={settings['sftp_folder']}"
    )
    context.log.info(
        f"{_LOG} [{settings['config_name']}] S3 raw paths | "
        f"upload_prefix={settings['raw_s3_date_path']} | "
        f"dedupe_prefix={settings['dedupe_prefix']}"
    )
    user = getattr(sftp_resource, "username", "unknown")
    masked_user = (
        user[:2] + "***" + user[-2:]
        if isinstance(user, str) and len(user) > 4
        else "***"
    )
    context.log.info(
        f"{_LOG} [{settings['config_name']}] SFTP identity | "
        f"host={getattr(sftp_resource, 'host', 'unknown')} | user={masked_user}"
    )


def _weekday_from_filename(file_name: str) -> int | None:
    """Extract weekday from an embedded YYYYMMDD or YYYY-MM-DD token."""

    if not file_name:
        return None

    for pattern in (r"(20\d{2})(\d{2})(\d{2})", r"(20\d{2})-(\d{2})-(\d{2})"):
        match = re.search(pattern, file_name)
        if not match:
            continue
        year, month, day = match.groups()
        try:
            return datetime(
                year=int(year),
                month=int(month),
                day=int(day),
                tzinfo=timezone.utc,
            ).weekday()
        except ValueError:
            continue
    return None


def _file_has_allowed_weekday(
    file_obj: Any, allowed_weekdays: set[int]
) -> bool:
    filename_weekday = _weekday_from_filename(
        str(getattr(file_obj, "filename", "") or "")
    )
    if filename_weekday is not None:
        return filename_weekday in allowed_weekdays

    return (
        datetime.fromtimestamp(
            float(getattr(file_obj, "st_mtime", 0) or 0),
            tz=timezone.utc,
        ).weekday()
        in allowed_weekdays
    )


def _filter_eligible_files(
    context: AssetExecutionContext,
    settings: dict[str, Any],
    files: list[Any],
) -> list[Any]:
    files = _filter_history_start_date(context, settings, files)
    allowed_weekdays = settings.get("allowed_weekdays")
    if allowed_weekdays:
        filtered_files = [
            f for f in files if _file_has_allowed_weekday(f, allowed_weekdays)
        ]
        context.log.info(
            f"{_LOG} [{settings['config_name']}] Eligible by weekday: "
            f"{len(filtered_files)}/{len(files)} "
            f"(history_and_incremental_allowed_weekdays={sorted(allowed_weekdays)})"
        )
        files = filtered_files

    if settings["min_file_age_seconds"] <= 0:
        return files
    now_ts = time.time()
    eligible_files = [
        f
        for f in files
        if now_ts - float(getattr(f, "st_mtime", 0) or 0)
        >= settings["min_file_age_seconds"]
    ]
    context.log.info(
        f"{_LOG} [{settings['config_name']}] Eligible by age: "
        f"{len(eligible_files)}/{len(files)} "
        f"(min_file_age_seconds={settings['min_file_age_seconds']})"
    )
    return eligible_files


def _select_files_to_upload(
    params: RawStageParams,
    settings: dict[str, Any],
    eligible_files: list[Any],
) -> list[Any]:
    already_uploaded = _get_uploaded_raw_gz_names(
        params.context,
        params.s3_resource,
        settings["dedupe_prefix"],
    )
    return [
        f
        for f in eligible_files
        if f"{sanitize_name(f.filename)}.gz" not in already_uploaded
    ]


def run_sftp_to_s3_raw_stage(
    params: RawStageParams,
) -> None:
    """Run New Horizon source-to-S3 raw transfer for one config."""

    settings = _resolve_settings(params)
    _log_stage_identity(
        params.context,
        params.sftp_resource,
        settings,
        params.run.run_type,
    )

    sftp_client = params.sftp_resource.get_client()
    try:
        ensure_sftp_keepalive(
            sftp_client,
            settings["keepalive_interval"],
            settings["sftp_timeout"],
        )

        all_files = get_sftp_files(
            params.context,
            sftp_client,
            settings["sftp_folder"],
            latest_batch_only=settings["latest_batch_only"],
        )
        if not all_files:
            params.context.log.info(
                f"{_LOG} [{settings['config_name']}] No files found on SFTP"
            )
            return

        eligible_files = _filter_eligible_files(
            params.context,
            settings,
            all_files,
        )
        if not eligible_files:
            params.context.log.info(
                f"{_LOG} [{settings['config_name']}] No files found; skipping"
            )
            return

        files_to_upload = _select_files_to_upload(
            params,
            settings,
            eligible_files,
        )
        params.context.log.info(
            f"{_LOG} [{settings['config_name']}] To upload: {len(files_to_upload)} "
            f"({len(eligible_files) - len(files_to_upload)} already uploaded)"
        )
        if not files_to_upload:
            return

        transfer_resources = SftpTransferResources(
            sftp_client=sftp_client,
            sftp_resource=params.sftp_resource,
            s3_resource=params.s3_resource,
            bucket=BUCKET,
        )
        retry_config = TransferRetryConfig(
            chunk_size=settings["chunk_size"],
            max_retries=settings["max_retries"],
            keepalive_interval=settings["keepalive_interval"],
            sftp_timeout=settings["sftp_timeout"],
        )
        batch_config = SftpBatchUploadConfig(
            sftp_folder=settings["sftp_folder"],
            s3_key_fn=(
                lambda fname: f"{settings['raw_s3_date_path']}/{sanitize_name(fname)}.gz"
            ),
        )

        success_count = upload_sftp_batch_to_s3(
            params.context,
            files_to_upload,
            transfer_resources=transfer_resources,
            retry_config=retry_config,
            batch_config=batch_config,
        )
        params.context.log.info(
            f"{_LOG} [{settings['config_name']}] Upload complete: "
            f"{success_count}/{len(files_to_upload)} succeeded"
        )
        if success_count < len(files_to_upload):
            raise RuntimeError(
                f"[{settings['config_name']}] Failed to upload "
                f"{len(files_to_upload) - success_count} file(s) to S3 raw"
            )
    finally:
        try:
            sftp_client.close()
        except (AttributeError, OSError, RuntimeError):
            pass
