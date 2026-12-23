"""Dataframe and S3 file parsing helpers used by APAC utils."""

import os
import re
import tempfile
import zipfile
from typing import Any, Dict, List, Optional, Set, Tuple

import pandas as pd
from botocore.exceptions import ClientError
from dagster_aws.s3 import S3Resource

from dagster import AssetExecutionContext
from sharkninja.common.constants import BUCKET

_ZIP_SUPPORTED_EXTENSIONS = (
    ".xlsx",
    ".xls",
    ".xlsm",
    ".xlsb",
    ".csv",
    ".txt",
)


def _is_supported_zip_member(member_name: str) -> bool:
    """Return True when a ZIP member is a supported visible data file."""

    member_lower = member_name.lower()
    return (
        not member_name.endswith("/")
        and not os.path.basename(member_name).startswith(".")
        and any(
            member_lower.endswith(ext) for ext in _ZIP_SUPPORTED_EXTENSIONS
        )
    )


def _parse_zip_member_to_dataframe(
    zf: zipfile.ZipFile,
    member_name: str,
    context: AssetExecutionContext,
    csv_read_kwargs: Optional[Dict[str, Any]] = None,
    excel_read_kwargs: Optional[Dict[str, Any]] = None,
) -> "pd.DataFrame":
    """Parse one supported ZIP member into a DataFrame."""

    tmp_fd, tmp_path = tempfile.mkstemp(
        prefix="zip_member_",
        suffix=os.path.splitext(member_name)[1],
    )
    os.close(tmp_fd)
    try:
        with zf.open(member_name) as member_file, open(
            tmp_path, "wb"
        ) as tmp_file:
            tmp_file.write(member_file.read())
        return parse_file_to_dataframe(
            tmp_path,
            os.path.basename(member_name),
            context,
            csv_read_kwargs=csv_read_kwargs,
            excel_read_kwargs=excel_read_kwargs,
        )
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)


def parse_zip_to_dataframe(
    zip_path: str,
    zip_filename: str,
    context: AssetExecutionContext,
    csv_read_kwargs: Optional[Dict[str, Any]] = None,
    member_names: Optional[Set[str]] = None,
    excel_read_kwargs: Optional[Dict[str, Any]] = None,
) -> "pd.DataFrame":
    """Parse a ZIP archive into a single DataFrame by reading all supported members."""

    frames: List["pd.DataFrame"] = []
    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            for member_name in zf.namelist():
                if (
                    member_names is not None
                    and member_name not in member_names
                ):
                    continue
                if not _is_supported_zip_member(member_name):
                    continue
                try:
                    df = _parse_zip_member_to_dataframe(
                        zf,
                        member_name,
                        context,
                        csv_read_kwargs=csv_read_kwargs,
                        excel_read_kwargs=excel_read_kwargs,
                    )
                    if not df.empty:
                        frames.append(df)
                except (ValueError, OSError, pd.errors.ParserError) as exc:
                    context.log.error(
                        f"Failed to parse member '{member_name}' in '{zip_filename}': {exc}"
                    )
    except (zipfile.BadZipFile, OSError) as exc:
        context.log.error(f"Error reading ZIP '{zip_filename}': {exc}")
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def parse_file_to_dataframe(
    file_path: str,
    filename: str,
    context: AssetExecutionContext,
    csv_read_kwargs: Optional[Dict[str, Any]] = None,
    excel_read_kwargs: Optional[Dict[str, Any]] = None,
) -> "pd.DataFrame":
    """Read a file (xlsx/xls/xlsm/xlsb/csv/zip) into a DataFrame."""

    file_lower = filename.lower()
    try:
        if file_lower.endswith((".xlsx", ".xls", ".xlsm", ".xlsb")):
            engine = "pyxlsb" if file_lower.endswith(".xlsb") else "openpyxl"
            return pd.read_excel(
                file_path,
                engine=engine,
                **(excel_read_kwargs or {}),
            )
        if file_lower.endswith((".csv", ".txt")):
            return pd.read_csv(file_path, **(csv_read_kwargs or {}))
        if file_lower.endswith(".zip"):
            return parse_zip_to_dataframe(
                file_path,
                filename,
                context,
                csv_read_kwargs=csv_read_kwargs,
                excel_read_kwargs=excel_read_kwargs,
            )
        context.log.warning(f"Unsupported file type: {filename}")
    except (ValueError, OSError, pd.errors.ParserError) as exc:
        context.log.error(f"Parse error for {filename}: {exc}")
    return pd.DataFrame()


def parse_bytes_to_dataframe(
    data: bytes,
    filename: str,
    context: AssetExecutionContext,
    csv_read_kwargs: Optional[Dict[str, Any]] = None,
    excel_read_kwargs: Optional[Dict[str, Any]] = None,
) -> "pd.DataFrame":
    """Write raw bytes to a temp file then parse it into a DataFrame."""

    with tempfile.NamedTemporaryFile(
        delete=False, suffix=os.path.splitext(filename)[1]
    ) as tmp:
        tmp.write(data)
        tmp_path = tmp.name
    try:
        return parse_file_to_dataframe(
            tmp_path,
            filename,
            context,
            csv_read_kwargs=csv_read_kwargs,
            excel_read_kwargs=excel_read_kwargs,
        )
    finally:
        try:
            os.remove(tmp_path)
        except OSError:
            pass


def unpivot_date_columns(
    df: "pd.DataFrame",
    context: AssetExecutionContext,
    file_name: str,
    date_col_pattern: str = r"^\d{1,2}_\d{1,2}_\d{2,4}$",
) -> "pd.DataFrame":
    """Melt date-like columns into long-form attribute/value rows."""

    _pattern = re.compile(date_col_pattern)
    all_cols = df.columns.tolist()
    date_cols = [c for c in all_cols if _pattern.match(str(c))]
    id_cols = [c for c in all_cols if c not in date_cols]
    if not date_cols:
        context.log.info(f"No date columns found to unpivot for {file_name}")
        return df
    context.log.info(
        f"Unpivoting {len(date_cols)} date column(s) for {file_name}: "
        f"{date_cols[:5]}{'...' if len(date_cols) > 5 else ''}"
    )
    return pd.melt(
        df,
        id_vars=id_cols,
        value_vars=date_cols,
        var_name="attribute",
        value_name="value",
    )


def get_processed_csv_files_from_s3(
    s3_resource: S3Resource,
    context: AssetExecutionContext,
    s3_base_path: str,
) -> Set[str]:
    """Return filenames of valid .csv files already present under an S3 prefix."""

    s3_client = s3_resource.get_client()
    processed: Set[str] = set()
    invalid = {"+", " ", "(", ")", "[", "]", "&", "#"}
    try:
        paginator = s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(
            Bucket=BUCKET, Prefix=f"{s3_base_path}/"
        ):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".csv"):
                    fname = obj["Key"].split("/")[-1]
                    if not any(c in fname for c in invalid):
                        processed.add(fname)
    except (ClientError, OSError) as exc:
        context.log.warning(f"Error scanning processed S3 prefix: {exc}")
    return processed


def get_s3_csv_files_with_timestamps(
    s3_resource: S3Resource,
    s3_base_path: str,
) -> List[Tuple[str, Any]]:
    """Return (relative_path, LastModified) tuples for valid .csv files under an S3 prefix."""

    invalid = {"+", " ", "(", ")", "[", "]", "&", "#"}
    file_data: List[Tuple[str, Any]] = []
    normalized_prefix = s3_base_path.rstrip("/") + "/"
    paginator = s3_resource.get_client().get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=normalized_prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.startswith(normalized_prefix):
                continue
            fname = obj["Key"].split("/")[-1]
            if obj["Key"].endswith(".csv") and not any(
                c in fname for c in invalid
            ):
                file_data.append(
                    (key[len(normalized_prefix) :], obj["LastModified"])
                )
    return file_data
