"""Shared LightSource integration helpers for APAC supply chain."""

import json
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import urlparse, urlunparse

import requests

from dagster import MaterializeResult
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
)

LS_SYNC_STATE_TABLE = (
    f"{APAC_SNOWFLAKE_DATABASE}.{APAC_SNOWFLAKE_SCHEMA}.LS_DELTA_SYNC_STATE"
)
WATERMARK_CANDIDATES = (
    "loaded_datetime_utc",
    "updated_at",
    "last_modified",
    "last_update_date",
)


@dataclass
class PushStats:
    """Operational counters captured for Dagster metadata."""

    rows_read: int = 0
    rows_sent: int = 0
    rows_success: int = 0
    rows_failed: int = 0
    request_id: Optional[str] = None

    def add(self, other: "PushStats") -> None:
        """Merge another stats object into this counter set."""
        self.rows_read += other.rows_read
        self.rows_sent += other.rows_sent
        self.rows_success += other.rows_success
        self.rows_failed += other.rows_failed
        if other.request_id:
            self.request_id = other.request_id


@dataclass
class SyncDecisionStats:
    """Record-level counters for delta synchronization flows."""

    processed: int = 0
    inserted: int = 0
    updated: int = 0
    skipped: int = 0
    failed: int = 0


def build_sync_materialize_result(
    *,
    sql_path: Path,
    sync_stats: SyncDecisionStats,
    duration_seconds: float,
    dry_run: bool,
) -> MaterializeResult:
    """Build standard metadata payload for LightSource delta sync assets."""
    return MaterializeResult(
        metadata={
            "sql_path": str(sql_path),
            "records_processed": sync_stats.processed,
            "inserted_count": sync_stats.inserted,
            "updated_count": sync_stats.updated,
            "skipped_count": sync_stats.skipped,
            "failed_count": sync_stats.failed,
            "duration_seconds": duration_seconds,
            "dry_run": str(dry_run),
        }
    )


@dataclass(frozen=True)
class SyncRecordOperations:
    """Entity-specific callables used by the generic sync loop."""

    get_record_key: Callable[[dict[str, Any]], str]
    build_source_payload: Callable[[dict[str, Any]], dict[str, Any]]
    search_record: Callable[[str], Optional[dict[str, Any]]]
    build_target_payload: Callable[[dict[str, Any]], dict[str, Any]]
    create_record: Callable[[dict[str, Any]], Any]
    update_record: Callable[
        [str, dict[str, Any], dict[str, Any], dict[str, Any]], Any
    ]


class GraphQLRequestError(Exception):
    """Represents transport or GraphQL response errors."""


SYNC_RECOVERABLE_ERRORS = (
    GraphQLRequestError,
    requests.Timeout,
    requests.ConnectionError,
    requests.HTTPError,
    ValueError,
    TypeError,
    KeyError,
    AttributeError,
)


def normalize_data(record: dict[str, Any]) -> dict[str, Any]:
    """Normalize a record for stable comparisons across Snowflake and GraphQL payloads."""
    normalized_record: dict[str, Any] = {}
    for key, value in record.items():
        normalized_record[str(key)] = _normalize_value(value)
    return normalized_record


def compare_records(
    source_dict: dict[str, Any],
    target_dict: dict[str, Any],
) -> dict[str, Any]:
    """Compare source and target records and report mismatched fields."""
    normalized_source = normalize_data(source_dict)
    normalized_target = normalize_data(target_dict)

    mismatch_fields = [
        field
        for field, source_value in normalized_source.items()
        if normalized_target.get(field) != source_value
    ]

    return {
        "full_match": not mismatch_fields,
        "mismatch_fields": mismatch_fields,
    }


def get_mismatch_payload(
    source: dict[str, Any],
    mismatch_fields: list[str],
) -> dict[str, Any]:
    """Build a payload containing only mismatched source fields."""
    normalized_source = normalize_data(source)
    return {
        field: normalized_source[field]
        for field in mismatch_fields
        if field in normalized_source
    }


def chunk_data(
    records: list[dict[str, Any]],
    batch_size: int,
) -> list[list[dict[str, Any]]]:
    """Split records into deterministic batches."""
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    return _chunked(records, batch_size)


def safe_api_call(
    func: Callable[[], Any],
    retries: int,
    *,
    backoff_seconds: float = 1.0,
) -> Any:
    """Execute an API callable with bounded retries and exponential backoff."""
    last_error: Optional[Exception] = None
    for attempt in range(retries + 1):
        try:
            return func()
        except (
            GraphQLRequestError,
            requests.Timeout,
            requests.ConnectionError,
            requests.HTTPError,
            ValueError,
        ) as exc:
            last_error = exc
            if attempt >= retries:
                break
            time.sleep(backoff_seconds * (2**attempt))

    raise GraphQLRequestError(f"API call failed after retries: {last_error}")


def sync_lightsource_records(
    *,
    context: Any,
    entity_name: str,
    records: list[dict[str, Any]],
    batch_size: int,
    operations: SyncRecordOperations,
) -> SyncDecisionStats:
    """Run a generic delta-sync loop for LightSource entities."""
    stats = SyncDecisionStats()

    for batch_index, batch in enumerate(
        chunk_data(records, batch_size), start=1
    ):
        context.log.info(
            "Processing %s batch %s with %s records",
            entity_name,
            batch_index,
            len(batch),
        )
        for source_record in batch:
            stats.processed += 1
            try:
                outcome = _sync_single_record(source_record, operations)
                if outcome == "inserted":
                    stats.inserted += 1
                elif outcome == "updated":
                    stats.updated += 1
                else:
                    stats.skipped += 1
            except SYNC_RECOVERABLE_ERRORS as exc:
                stats.failed += 1
                context.log.exception(
                    "Failed processing %s record '%s': %s",
                    entity_name,
                    _safe_record_key(source_record, operations),
                    exc,
                )

    return stats


def _safe_record_key(
    source_record: dict[str, Any],
    operations: SyncRecordOperations,
) -> str:
    """Internal helper for safe record key."""
    try:
        payload = operations.build_source_payload(source_record)
        return operations.get_record_key(payload) or "<unknown>"
    except SYNC_RECOVERABLE_ERRORS:
        return "<unknown>"


def _sync_single_record(
    source_record: dict[str, Any],
    operations: SyncRecordOperations,
) -> str:
    """Internal helper for sync single record."""
    source_payload = operations.build_source_payload(source_record)
    record_key = operations.get_record_key(source_payload)
    target_record = operations.search_record(record_key)

    if target_record is None:
        operations.create_record(source_payload)
        return "inserted"

    comparison = compare_records(
        source_payload,
        operations.build_target_payload(target_record),
    )
    if comparison["full_match"]:
        return "skipped"

    mismatch_payload = get_mismatch_payload(
        source_payload,
        comparison["mismatch_fields"],
    )
    operations.update_record(
        record_key,
        target_record,
        source_payload,
        mismatch_payload,
    )
    return "updated"


class LightSourceGraphQLClient:
    """Reusable GraphQL client with retry and rate-limit support."""

    def __init__(
        self,
        endpoint: Optional[str] = None,
        api_key: Optional[str] = None,
        **options: Any,
    ) -> None:
        """Initialize the instance with required dependencies."""
        supported_options = {
            "timeout_seconds",
            "max_retries",
            "backoff_seconds",
            "session",
            "headers",
        }
        unknown_options = set(options) - supported_options
        if unknown_options:
            unknown = ", ".join(sorted(unknown_options))
            raise TypeError(f"Unsupported GraphQL client option(s): {unknown}")

        endpoint_value = endpoint or os.getenv("LS_GRAPHQL_DOMAIN")
        api_key_value = api_key or os.getenv("LS_API_KEY")
        self.timeout_seconds = int(options.get("timeout_seconds", 30))
        self.max_retries = int(options.get("max_retries", 3))
        self.backoff_seconds = float(options.get("backoff_seconds", 1.0))
        session = options.get("session")
        self.session = session or requests.Session()
        provided_headers = dict(options.get("headers") or {})
        self.headers = self._build_headers(
            provided_headers, api_key_value or ""
        )

        if not endpoint_value:
            raise ValueError("LS_GRAPHQL_DOMAIN is required")
        if not api_key_value:
            raise ValueError("LS_API_KEY is required")

        self.endpoint: str = _normalize_graphql_endpoint(endpoint_value)

    def _build_headers(
        self,
        provided_headers: dict[str, str],
        api_key: str,
    ) -> dict[str, str]:
        """Internal helper for build headers."""
        headers: dict[str, str] = dict(provided_headers)
        headers.setdefault("Content-Type", "application/json")
        headers.setdefault("Origin", "https://lightsource.ai")
        api_key_header = os.getenv("LS_API_KEY_HEADER", "Authorization")
        if api_key_header not in headers:
            if api_key_header.lower() == "authorization":
                headers["Authorization"] = f"Bearer {api_key}"
            else:
                headers[api_key_header] = api_key
        return headers

    def execute(
        self,
        query: str,
        variables: Optional[dict[str, Any]] = None,
        *,
        retry_graphql_errors: bool = True,
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Execute a GraphQL request and return response data plus request ID."""
        payload: dict[str, Any] = {
            "query": query,
            "variables": variables or {},
        }
        last_exc: Optional[Exception] = None

        for attempt in range(self.max_retries + 1):
            try:
                response = self.session.post(
                    self.endpoint,
                    json=payload,
                    headers=self.headers,
                    timeout=self.timeout_seconds,
                )

                request_id = (
                    response.headers.get("x-request-id")
                    or response.headers.get("x-correlation-id")
                    or response.headers.get("cf-ray")
                )

                if response.status_code == 429 and attempt < self.max_retries:
                    retry_after = _parse_retry_after(
                        response.headers.get("Retry-After")
                    )
                    sleep_seconds = retry_after or (
                        self.backoff_seconds * (2**attempt)
                    )
                    time.sleep(sleep_seconds)
                    continue

                if response.status_code >= 500 and attempt < self.max_retries:
                    time.sleep(self.backoff_seconds * (2**attempt))
                    continue

                response.raise_for_status()
                body = response.json()

                if body.get("errors"):
                    details = "; ".join(
                        err.get("message", "Unknown GraphQL error")
                        for err in body["errors"]
                    )
                    raise GraphQLRequestError(details)

                return body.get("data", {}), request_id

            except (
                requests.Timeout,
                requests.ConnectionError,
                requests.HTTPError,
                ValueError,
                GraphQLRequestError,
            ) as exc:
                last_exc = exc
                if (
                    isinstance(exc, GraphQLRequestError)
                    and not retry_graphql_errors
                ):
                    break
                if attempt < self.max_retries:
                    time.sleep(self.backoff_seconds * (2**attempt))
                    continue
                break

        raise GraphQLRequestError(f"GraphQL request failed: {last_exc}")


def _load_custom_property_columns(
    mapping_file_path: Path,
    fallback_columns: list[str],
) -> list[str]:
    """Internal helper for load custom property columns."""
    if not mapping_file_path.exists():
        return fallback_columns

    loaded_columns: list[str] = []
    try:
        for line in mapping_file_path.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue

            # Supports either plain values per line or key=value entries.
            if "=" in stripped:
                _, value = stripped.split("=", 1)
                stripped = value.strip()

            if stripped and stripped not in loaded_columns:
                loaded_columns.append(stripped)
    except OSError:
        return fallback_columns

    return loaded_columns or fallback_columns


def _parse_json_like(value: Any) -> Any:
    """Internal helper for parse json like."""
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return None
        try:
            return json.loads(stripped)
        except ValueError:
            return None
    return None


def _extract_existing_properties(
    part_node: dict[str, Any],
) -> list[dict[str, str]]:
    """Internal helper for extract existing properties."""
    edges = (
        part_node.get("latestRevision", {})
        .get("customProperties", {})
        .get("edges", [])
    )

    properties: list[dict[str, str]] = []
    for edge in edges:
        node = edge.get("node", {})
        name = node.get("propertyMetadata", {}).get("name")
        value = node.get("stringValue")
        if value is None and node.get("numberValue") is not None:
            value = str(node.get("numberValue"))
        if not name or value is None:
            continue
        properties.append({"name": str(name), "value": str(value)})

    return properties


def _extract_existing_property_details(
    part_node: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    """Internal helper for extract existing property details."""
    edges = (
        part_node.get("latestRevision", {})
        .get("customProperties", {})
        .get("edges", [])
    )

    properties: dict[str, dict[str, Optional[str]]] = {}
    for edge in edges:
        node = edge.get("node", {})
        metadata = node.get("propertyMetadata", {})
        name = metadata.get("name")
        if not name:
            continue
        string_value = node.get("stringValue")
        number_value = node.get("numberValue")
        value = string_value
        if value is None and number_value is not None:
            value = str(number_value)
        properties[str(name).strip().lower()] = {
            "name": str(name),
            "value": str(value) if value is not None else None,
            "string_value": (
                str(string_value) if string_value is not None else None
            ),
            "number_value": (
                str(number_value) if number_value is not None else None
            ),
            "metadata_id": (
                str(metadata.get("id")) if metadata.get("id") else None
            ),
            "value_type": (
                str(metadata.get("valueType"))
                if metadata.get("valueType")
                else None
            ),
        }

    return properties


def _extract_existing_programs(part_node: dict[str, Any]) -> list[str]:
    """Internal helper for extract existing programs."""
    edges = part_node.get("programs", {}).get("edges", [])
    programs: list[str] = []
    for edge in edges:
        name = edge.get("node", {}).get("name")
        if name:
            programs.append(str(name))
    return programs


def _normalized_str(value: Any) -> str:
    """Internal helper for normalized str."""
    return str(value).strip() if value is not None else ""


def _normalize_value(value: Any) -> Any:
    """Internal helper for normalize value."""
    normalized_value: Any = value
    if isinstance(value, dict):
        normalized_value = {
            str(key): _normalize_value(nested_value)
            for key, nested_value in sorted(
                value.items(), key=lambda item: str(item[0])
            )
        }
    elif isinstance(value, list):
        normalized_items = [_normalize_value(item) for item in value]
        sortable_items = all(
            isinstance(item, (str, int, float, bool, type(None)))
            for item in normalized_items
        )
        if sortable_items:
            normalized_value = sorted(normalized_items)
        else:
            normalized_value = sorted(
                normalized_items,
                key=lambda item: json.dumps(item, sort_keys=True, default=str),
            )
    elif isinstance(value, datetime):
        normalized_dt = (
            value.astimezone(timezone.utc)
            if value.tzinfo
            else value.replace(tzinfo=timezone.utc)
        )
        normalized_value = normalized_dt.isoformat()
    elif isinstance(value, Decimal):
        normalized_value = _decimal_to_graphql_value(value)
    elif isinstance(value, str):
        normalized_value = re.sub(r"\s+", " ", value).strip()
    return normalized_value


def _normalized_text(value: Any) -> str:
    """Internal helper for normalized text."""
    return re.sub(r"\s+", " ", _normalized_str(value)).strip()


def _parse_bool_like(value: Any) -> Optional[bool]:
    """Internal helper for parse bool like."""
    value_str = _normalized_str(value).lower()
    if value_str in {"true", "t", "yes", "y", "1"}:
        return True
    if value_str in {"false", "f", "no", "n", "0"}:
        return False
    return None


def _values_match(source_value: Any, existing_value: Any) -> bool:
    """Internal helper for values match."""
    source_text = _normalized_text(source_value)
    existing_text = _normalized_text(existing_value)
    if source_text == existing_text:
        return True

    source_bool = _parse_bool_like(source_text)
    existing_bool = _parse_bool_like(existing_text)
    if source_bool is not None and existing_bool is not None:
        return source_bool == existing_bool

    source_dt = _as_datetime(source_text)
    existing_dt = _as_datetime(existing_text)
    if source_dt and existing_dt:
        return source_dt == existing_dt

    return False


def _parse_decimal(value: Any) -> Optional[Decimal]:
    """Internal helper for parse decimal."""
    value_str = _normalized_str(value).replace(",", "")
    if not value_str:
        return None
    try:
        return Decimal(value_str)
    except (InvalidOperation, ValueError):
        return None


def _decimal_to_graphql_value(value: Decimal) -> str:
    """Internal helper for decimal to graphql value."""
    value = value.normalize()
    if value == value.to_integral():
        return format(value.quantize(Decimal("1")), "f")
    return format(value, "f")


def _property_values_match(
    source_value: Any,
    existing_property: dict[str, Any],
) -> bool:
    """Internal helper for property values match."""
    source_str = _normalized_str(source_value)
    existing_str = _normalized_str(existing_property.get("value"))

    existing_number_value = existing_property.get("number_value")
    value_type = str(existing_property.get("value_type") or "").upper()
    if existing_number_value is not None or value_type == "NUMBER_VALUE":
        source_decimal = _parse_decimal(source_str)
        existing_decimal = _parse_decimal(
            existing_number_value or existing_str
        )
        if source_decimal is not None and existing_decimal is not None:
            return source_decimal == existing_decimal

    if _values_match(source_str, existing_str):
        return True

    source_decimal = _parse_decimal(source_str)
    existing_decimal = _parse_decimal(existing_str)
    numeric_format_hint = any(
        char in source_str + existing_str for char in ".eE"
    )
    if (
        numeric_format_hint
        and source_decimal is not None
        and existing_decimal is not None
    ):
        return source_decimal == existing_decimal

    return False


def _build_custom_property_update(
    metadata_id: str,
    source_value: Any,
    existing_property: dict[str, Any],
) -> Optional[dict[str, Any]]:
    """Internal helper for build custom property update."""
    update: dict[str, Any] = {
        "metadataInfoId": metadata_id,
        "visibility": "INTERNAL",
    }

    value_type = str(existing_property.get("value_type") or "").upper()
    if (
        existing_property.get("number_value") is not None
        or value_type == "NUMBER_VALUE"
    ):
        source_decimal = _parse_decimal(source_value)
        if source_decimal is None:
            return None
        update["numberValue"] = _decimal_to_graphql_value(source_decimal)
    else:
        update["stringValue"] = _normalized_str(source_value)

    return update


def _normalized_str_list(values: list[Any]) -> list[str]:
    """Internal helper for normalized str list."""
    return sorted(
        {
            _normalized_str(value).lower()
            for value in values
            if _normalized_str(value)
        }
    )


def _extract_existing_subcomponents(
    part_node: dict[str, Any],
) -> list[dict[str, str]]:
    """Internal helper for extract existing subcomponents."""
    edges = (
        part_node.get("latestRevision", {})
        .get("activeSubcomponents", {})
        .get("edges", [])
    )

    subcomponents: list[dict[str, str]] = []
    for edge in edges:
        node = edge.get("node", {})
        child_external_id = (
            node.get("childPartRevision", {}).get("part", {}).get("externalId")
        )
        if not child_external_id:
            continue

        output: dict[str, str] = {
            "subcomponentExternalId": str(child_external_id)
        }
        if node.get("quantity") is not None:
            output["quantity"] = str(node["quantity"])
        subcomponents.append(output)

    return subcomponents


def _chunked(
    values: list[dict[str, Any]], chunk_size: int
) -> list[list[dict[str, Any]]]:
    """Internal helper for chunked."""
    return [
        values[i : i + chunk_size] for i in range(0, len(values), chunk_size)
    ]


def _parse_retry_after(value: Optional[str]) -> float:
    """Internal helper for parse retry after."""
    if not value:
        return 0.0
    try:
        return max(float(value), 0.0)
    except ValueError:
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            now = datetime.now(dt.tzinfo)
            return max((dt - now).total_seconds(), 0.0)
        except ValueError:
            return 0.0


def _normalize_graphql_endpoint(endpoint: str) -> str:
    """Internal helper for normalize graphql endpoint."""
    value = endpoint.strip()
    if not value:
        raise ValueError("LS_GRAPHQL_DOMAIN is required")

    # Domain-only input (e.g. lightsource.ai) is converted to API GraphQL URL.
    if "://" not in value:
        domain = value.strip("/")
        if not domain:
            raise ValueError("LS_GRAPHQL_DOMAIN is required")
        api_domain = (
            domain if domain.lower().startswith("api.") else f"api.{domain}"
        )
        return f"https://{api_domain}/graphql"

    parsed = urlparse(value)
    if not parsed.scheme or not parsed.netloc:
        raise ValueError("LS_GRAPHQL_DOMAIN must be a valid URL or domain")

    path = parsed.path.rstrip("/")
    if not path:
        path = "/graphql"

    return urlunparse(parsed._replace(path=path))


def _read_sql(path: Path) -> str:
    """Internal helper for read sql."""
    return path.read_text(encoding="utf-8")


def _extract_table_name_from_create_sql(sql_text: str) -> Optional[str]:
    """Internal helper for extract table name from create sql."""
    match = re.search(
        r"create\s+or\s+replace\s+transient\s+table\s+([^\s(]+)",
        sql_text,
        flags=re.IGNORECASE,
    )
    return match.group(1) if match else None


def _build_source_query(sql_text: str) -> str:
    """Internal helper for build source query."""
    if re.search(r"\bselect\b", sql_text, flags=re.IGNORECASE):
        return sql_text.strip().rstrip(";")

    table_name = _extract_table_name_from_create_sql(sql_text)
    if not table_name:
        raise ValueError("Unable to infer source table from SQL file")
    return f"SELECT * FROM {table_name}"


def _normalize_row(row: dict[str, Any]) -> dict[str, Any]:
    """Internal helper for normalize row."""
    return {str(k).lower(): v for k, v in row.items()}


def _first_present(
    row: dict[str, Any], columns: tuple[str, ...]
) -> Optional[str]:
    """Internal helper for first present."""
    for column in columns:
        value = row.get(column)
        if value is None:
            continue
        value_str = str(value).strip()
        if value_str:
            return value_str
    return None


def _column_to_label(column_name: str) -> str:
    """Internal helper for column to label."""
    return column_name.replace("_", " ").title()


def _as_datetime(value: Any) -> Optional[datetime]:
    """Internal helper for as datetime."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return (
            value.astimezone(timezone.utc)
            if value.tzinfo
            else value.replace(tzinfo=timezone.utc)
        )
    if isinstance(value, str):
        value_str = value.strip()
        value_str = re.sub(r"\s+Z$", "+00:00", value_str, flags=re.IGNORECASE)
        value_str = re.sub(r"Z$", "+00:00", value_str, flags=re.IGNORECASE)
        try:
            dt = datetime.fromisoformat(value_str)
            return (
                dt.astimezone(timezone.utc)
                if dt.tzinfo
                else dt.replace(tzinfo=timezone.utc)
            )
        except ValueError:
            return None
    return None


def _find_watermark_column(rows: list[dict[str, Any]]) -> Optional[str]:
    """Internal helper for find watermark column."""
    if not rows:
        return None
    keys = set(rows[0].keys())
    for candidate in WATERMARK_CANDIDATES:
        if candidate in keys:
            return candidate
    return None


def _fetch_rows_with_incremental(
    connection: Any,
    sql_file_path: Path,
    since_ts: Optional[datetime],
    full_refresh: bool,
) -> tuple[list[dict[str, Any]], Optional[datetime], Optional[str]]:
    """Internal helper for fetch rows with incremental."""
    sql_text = _read_sql(sql_file_path)
    base_query = _build_source_query(sql_text)

    cursor = connection.cursor()
    try:
        cursor.execute(base_query)
        rows = cursor.fetchall()
        columns = [d[0].lower() for d in cursor.description]
        dict_rows = [_normalize_row(dict(zip(columns, row))) for row in rows]
    finally:
        cursor.close()

    watermark_col = _find_watermark_column(dict_rows)

    if not full_refresh and since_ts and watermark_col:
        filtered: list[dict[str, Any]] = []
        for row in dict_rows:
            dt = _as_datetime(row.get(watermark_col))
            if dt and dt > since_ts:
                filtered.append(row)
        dict_rows = filtered

    latest_seen_ts: Optional[datetime] = None
    if watermark_col:
        for row in dict_rows:
            dt = _as_datetime(row.get(watermark_col))
            if dt and (latest_seen_ts is None or dt > latest_seen_ts):
                latest_seen_ts = dt

    return dict_rows, latest_seen_ts, watermark_col


def _ensure_state_table(connection: Any) -> None:
    """Internal helper for ensure state table."""
    ddl = f"""
    CREATE TABLE IF NOT EXISTS {LS_SYNC_STATE_TABLE} (
        entity_name VARCHAR,
        last_success_ts_utc TIMESTAMP_TZ,
        last_run_id VARCHAR,
        updated_ts_utc TIMESTAMP_TZ,
        _loaded_at TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP()
    )
    """
    cursor = connection.cursor()
    try:
        cursor.execute(ddl)
    finally:
        cursor.close()


def _get_state_timestamp(
    connection: Any, entity_name: str
) -> Optional[datetime]:
    """Internal helper for get state timestamp."""
    cursor = connection.cursor()
    try:
        cursor.execute(
            f"SELECT last_success_ts_utc FROM {LS_SYNC_STATE_TABLE} WHERE entity_name = %s",
            (entity_name,),
        )
        row = cursor.fetchone()
        return _as_datetime(row[0]) if row else None
    finally:
        cursor.close()


def _upsert_state_timestamp(
    connection: Any,
    entity_name: str,
    last_success_ts_utc: datetime,
    run_id: str,
) -> None:
    """Internal helper for upsert state timestamp."""
    now = datetime.now(timezone.utc)
    cursor = connection.cursor()
    try:
        cursor.execute(
            f"""
            MERGE INTO {LS_SYNC_STATE_TABLE} t
            USING (
                SELECT
                    %s AS entity_name,
                    %s AS last_success_ts_utc,
                    %s AS last_run_id,
                    %s AS updated_ts_utc
            ) s
            ON t.entity_name = s.entity_name
            WHEN MATCHED THEN UPDATE SET
                last_success_ts_utc = s.last_success_ts_utc,
                last_run_id = s.last_run_id,
                updated_ts_utc = s.updated_ts_utc
            WHEN NOT MATCHED THEN INSERT (
                entity_name, last_success_ts_utc, last_run_id, updated_ts_utc
            ) VALUES (
                s.entity_name, s.last_success_ts_utc, s.last_run_id, s.updated_ts_utc
            )
            """,
            (entity_name, last_success_ts_utc, run_id, now),
        )
    finally:
        cursor.close()


def _get_effective_since_ts(
    configured_since_ts: Optional[str],
    state_since_ts: Optional[datetime],
) -> Optional[datetime]:
    """Internal helper for get effective since ts."""
    if configured_since_ts:
        parsed = _as_datetime(configured_since_ts)
        if not parsed:
            raise ValueError(f"Invalid since_ts format: {configured_since_ts}")
        return parsed
    return state_since_ts
