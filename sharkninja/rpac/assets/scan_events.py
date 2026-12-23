"""Dagster assets for the RPAC warehouse pallet scanning-events pipeline.

Anexya drops CSV exports of the RFID scan events into one folder per operation
type in its OWN S3 bucket. Only ``/order_packing/`` (the current Open Pack
Validation process) is loaded — ``/shipping/``, ``/shipping_hh/`` and
``/checkload/`` are legacy 2023 operations no longer in use; see
``_constants.FOLDERS``. This module builds ONE asset per loaded folder (see
``folder_assets``); each asset:

    1. lists the .csv files in that folder (Anexya-owned bucket),
    2. copies each NEW file into our S3 bucket (``DAGSTER_AWS_BUCKET``),
       rewriting only the CSV header so column names are clean identifiers
       (``.`` and other non-identifier chars -> ``_``, upper-cased); data rows
       are copied byte-for-byte. Files already present in the landing prefix
       are neither re-downloaded nor re-uploaded,
    3. ensures the folder's Snowflake table exists and reconciles its columns —
       any genuinely new column is added to the RIGHT — then ``COPY INTO`` it,
       matching columns BY NAME so a file missing a column loads NULL for it.

New-file detection is delegated to Snowflake: ``COPY INTO ... FORCE = FALSE``
skips files already in the table's load history. The header rewrite is
deterministic, so a re-landed file would keep a stable S3 ETag and Snowflake
would skip it anyway — but we avoid the S3 round-trip entirely by not
re-downloading or re-uploading files already in the landing prefix; only their
header row is read (ranged) to derive the COPY column mapping.
"""

import csv
import io
import re
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, cast

import boto3
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants as common_constants

from .. import _constants, _snowflake

_NON_IDENTIFIER = re.compile(r"[^0-9A-Za-z]+")

# Max files per COPY statement (Snowflake FILES = (...) caps at 1000).
_COPY_BATCH_SIZE = 900

# Bytes to fetch when we only need a file's header line. Generously sized: the
# widest known feed is ~42 columns, far under this.
_HEADER_PROBE_BYTES = 65536


def _source_s3_client() -> Any:
    """Returns a boto3 S3 client for the Anexya-owned source bucket.

    Uses the dedicated Anexya credentials (not the shared DAGSTER_AWS_* keys,
    which only reach our own account). Fails fast if they are not configured.
    """
    key_id = dagster.EnvVar(
        _constants.SOURCE_AWS_ACCESS_KEY_ID_ENV
    ).get_value()
    secret_key = dagster.EnvVar(
        _constants.SOURCE_AWS_SECRET_ACCESS_KEY_ENV
    ).get_value()
    bucket = dagster.EnvVar(_constants.SOURCE_BUCKET_ENV).get_value()
    if not (key_id and secret_key and bucket):
        raise dagster.Failure(
            "Anexya source S3 credentials are not configured. Set the "
            f"{_constants.SOURCE_AWS_ACCESS_KEY_ID_ENV}, "
            f"{_constants.SOURCE_AWS_SECRET_ACCESS_KEY_ENV} and "
            f"{_constants.SOURCE_BUCKET_ENV} environment variables."
        )
    return boto3.client(
        "s3",
        region_name=_constants.SOURCE_REGION,
        aws_access_key_id=key_id,
        aws_secret_access_key=secret_key,
    )


def _normalize_column(name: str) -> str:
    """Normalizes a source column name to a clean Snowflake identifier.

    ``Operation.Name`` -> ``OPERATION_NAME``; ``PO#`` -> ``PO``.
    """
    normalized = _NON_IDENTIFIER.sub("_", name.strip()).strip("_").upper()
    return normalized or "COL"


def _read_header_columns(data: bytes) -> list[str]:
    """Returns the file's normalized column names, in file order.

    Reads only the first line; the file itself is copied unchanged (the load
    uses SKIP_HEADER = 1 and maps columns positionally from this list).
    """
    newline = data.find(b"\n")
    header_bytes = data if newline == -1 else data[:newline]
    header_text = header_bytes.rstrip(b"\r").decode("utf-8-sig")
    fields = next(csv.reader(io.StringIO(header_text)))
    return [_normalize_column(field) for field in fields]


def _get_header_bytes(client: Any, bucket: str, key: str) -> bytes:
    """Returns enough of ``key`` to contain its header line.

    Fetches only the first ``_HEADER_PROBE_BYTES`` via a ranged GET so we can
    read a file's columns without downloading its whole body. Falls back to a
    full read in the (pathological) case that the header line is longer than
    the probe window, so a truncated header can never yield wrong columns.
    """
    head = client.get_object(
        Bucket=bucket, Key=key, Range=f"bytes=0-{_HEADER_PROBE_BYTES - 1}"
    )["Body"].read()
    if b"\n" not in head and len(head) >= _HEADER_PROBE_BYTES:
        head = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    return head


def _normalize_header_row(body: bytes, columns: list[str]) -> bytes:
    """Returns ``body`` with its header row replaced by ``columns``.

    Data rows are copied byte-for-byte; only the first line is rewritten so the
    landing copy carries clean identifiers. Normalized names are ``[A-Z0-9_]``
    only, so a plain comma join never needs quoting. The original line
    terminator (``\\r\\n`` or ``\\n``) is preserved.
    """
    newline_idx = body.find(b"\n")
    crlf = (
        newline_idx > 0 and body[newline_idx - 1 : newline_idx + 1] == b"\r\n"
    )
    terminator = b"\r\n" if crlf else b"\n"
    header = ",".join(columns).encode("utf-8")
    if newline_idx == -1:
        return header + terminator
    return header + terminator + body[newline_idx + 1 :]


def _build_folder_asset(
    source_prefix: str, table_name: str
) -> dagster.AssetsDefinition:
    """Builds the single asset that loads one Anexya folder into its table."""
    slug = table_name.lower()
    landing_prefix = f"{_constants.S3_PREFIX}/{slug}"
    qualified_table = f"{_constants.SCHEMA_NAME}.{table_name}"
    stage_name = f"{_constants.SCHEMA_NAME}.{table_name}_STAGE"

    @dagster.asset(
        name=f"rpac_{slug}",
        group_name=_constants.GROUP_NAME,
        compute_kind=common_constants.SNOWFLAKE,
    )
    def _folder_asset(  # pylint: disable=too-many-locals
        context: dagster.AssetExecutionContext,
        new_s3_resource: s3.S3Resource,
        snowflake: SnowflakeResource,
    ) -> None:
        source_client = _source_s3_client()
        source_bucket = cast(
            str, dagster.EnvVar(_constants.SOURCE_BUCKET_ENV).get_value()
        )
        dest_client = new_s3_resource.get_client()
        dest_bucket = cast(
            str, dagster.EnvVar("DAGSTER_AWS_BUCKET").get_value()
        )
        # Keep any leading slash (these Transfer Family keys carry one).
        prefix = source_prefix.rstrip("/")
        suffix = _constants.SOURCE_FILE_SUFFIX.lower()

        source_paginator = source_client.get_paginator("list_objects_v2")
        source_keys = [
            obj["Key"]
            for page in source_paginator.paginate(
                Bucket=source_bucket, Prefix=f"{prefix}/"
            )
            for obj in page.get("Contents", [])
            if obj["Key"].lower().endswith(suffix)
        ]
        context.log.info(
            "Found %d %s file(s) in s3://%s/%s/",
            len(source_keys),
            suffix,
            source_bucket,
            prefix,
        )

        # File names already in our landing prefix. The header-normalizing copy
        # is deterministic and S3 put_object is atomic, so a name already
        # present means a complete, correct landing object -> we can skip both
        # the full download and the re-upload for it.
        dest_paginator = dest_client.get_paginator("list_objects_v2")
        landed: set[str] = {
            obj["Key"].rsplit("/", 1)[-1]
            for page in dest_paginator.paginate(
                Bucket=dest_bucket, Prefix=f"{landing_prefix}/"
            )
            for obj in page.get("Contents", [])
        }

        # Learn each file's (normalized) column names/order and group files by
        # header so a differently-shaped file gets its own positional COPY
        # mapping. Only NEW files are downloaded in full and re-uploaded with a
        # normalized header; for already-landed files we only read the header
        # row (ranged) to derive the mapping. They stay in the COPY regardless,
        # where FORCE = FALSE skips whatever is already loaded.
        groups: dict[tuple[str, ...], list[str]] = defaultdict(list)
        ordered_columns: list[str] = []
        seen: set[str] = set()
        uploaded = 0
        for key in source_keys:
            file_name = key.rsplit("/", 1)[-1]
            if file_name in landed:
                columns = _read_header_columns(
                    _get_header_bytes(source_client, source_bucket, key)
                )
            else:
                body = source_client.get_object(Bucket=source_bucket, Key=key)[
                    "Body"
                ].read()
                columns = _read_header_columns(body)
                dest_client.put_object(
                    Bucket=dest_bucket,
                    Key=f"{landing_prefix}/{file_name}",
                    Body=_normalize_header_row(body, columns),
                )
                uploaded += 1
            for col in columns:
                if col not in seen:
                    seen.add(col)
                    ordered_columns.append(col)
            groups[tuple(columns)].append(file_name)
        context.log.info(
            "Landed %d new file(s) to s3://%s/%s/; %d already present "
            "(skipped download + upload). %d distinct header(s).",
            uploaded,
            dest_bucket,
            landing_prefix,
            len(source_keys) - uploaded,
            len(groups),
        )

        columns_added: list[str] = []
        with snowflake.get_connection() as conn:
            client = _snowflake.Client(context.log, conn)
            client.create_schema()
            client.ensure_stage(landing_prefix, stage_name)
            client.create_table_if_absent(qualified_table, ordered_columns)

            existing = client.existing_columns(qualified_table)
            columns_added = [
                col for col in ordered_columns if col not in existing
            ]
            if columns_added:
                context.log.info(
                    "Adding %d new column(s) to %s (right): %s",
                    len(columns_added),
                    qualified_table,
                    columns_added,
                )
                client.add_columns(qualified_table, columns_added)

            loaded_at = datetime.now(timezone.utc).isoformat()
            for columns_tuple, file_names in groups.items():
                for start in range(0, len(file_names), _COPY_BATCH_SIZE):
                    batch = file_names[start : start + _COPY_BATCH_SIZE]
                    client.copy_files(
                        qualified_table,
                        stage_name,
                        batch,
                        list(columns_tuple),
                        loaded_at,
                    )

        context.log.info("COPY INTO %s complete", qualified_table)
        context.add_output_metadata(
            {
                "table": qualified_table,
                "source_prefix": f"{prefix}/",
                "landing_prefix": landing_prefix,
                "source_file_count": len(source_keys),
                "files_uploaded_this_run": uploaded,
                "distinct_header_count": len(groups),
                "column_count": len(ordered_columns),
                "columns_added_this_run": columns_added,
            }
        )

    return _folder_asset


folder_assets: list[dagster.AssetsDefinition] = [
    _build_folder_asset(source_prefix, table_name)
    for source_prefix, table_name in _constants.FOLDERS
]
