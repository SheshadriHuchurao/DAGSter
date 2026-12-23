"""Dagster asset for delta-based LightSource item synchronization."""

from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import partial
from typing import Any

from dagster_snowflake import SnowflakeResource
from snowflake.connector.errors import Error as SnowflakeError

from dagster import Field, MaterializeResult, asset
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
    GROUP_NAME,
)
from sharkninja.apac_supply_chain.light_source_constant import (
    COMMON_BACKOFF_SECONDS,
    COMMON_FALLBACK_CUSTOM_PROPERTY_COLUMNS,
    COMMON_MAX_RETRIES,
    ITEM_BATCH_SIZE,
    ITEM_SQL_PATH,
)
from sharkninja.apac_supply_chain.resources.lightsource_hash_state import (
    HashStateUpsertSpec,
    ensure_hash_state_table,
    fetch_hashes,
    upsert_hash_state_bulk_mode,
    upsert_hash_state_row_mode,
)
from sharkninja.apac_supply_chain.resources.lightsource_item_graphql import (
    LightSourceItemGraphQL,
)
from sharkninja.apac_supply_chain.resources.lightsource_snowflake import (
    LightSourceSnowflake,
)
from sharkninja.apac_supply_chain.resources.lightsource_util import (
    SyncRecordOperations,
    _fetch_rows_with_incremental,
    _get_effective_since_ts,
    _normalize_row,
    _parse_json_like,
    build_sync_materialize_result,
    normalize_data,
    safe_api_call,
    sync_lightsource_records,
)

ITEM_PIPELINE_CONFIG = {
    "batch_size": Field(int, is_required=False, default_value=ITEM_BATCH_SIZE),
    "dry_run": Field(bool, is_required=False, default_value=False),
    "full_refresh": Field(bool, is_required=False, default_value=False),
    "since_ts": Field(str, is_required=False, default_value=""),
    "incremental_lookback_minutes": Field(
        int, is_required=False, default_value=120
    ),
    "hash_skip_enabled": Field(bool, is_required=False, default_value=True),
    "hash_bulk_upsert_threshold": Field(
        int, is_required=False, default_value=500
    ),
}

_ITEM_HASH_STATE_TABLE = (
    f"{APAC_SNOWFLAKE_DATABASE}.{APAC_SNOWFLAKE_SCHEMA}."
    "LS_ITEM_DELTA_HASH_STATE"
)
_ITEM_PIPELINE_FALLBACK_ERRORS = (
    SnowflakeError,
    ValueError,
    TypeError,
    KeyError,
    AttributeError,
    RuntimeError,
)


@dataclass(frozen=True)
class _ItemSourceLoadResult:
    """Internal container for ItemSourceLoadResult state."""

    records: list[dict[str, Any]]
    latest_seen_ts: datetime | None
    watermark_col: str | None


@dataclass(frozen=True)
class _ItemHashGateResult:
    """Internal container for ItemHashGateResult state."""

    records: list[dict[str, Any]]
    record_hashes: dict[str, str]
    hash_skipped_count: int
    hash_changed_count: int
    hash_state_enabled: bool


@dataclass(frozen=True)
class _ItemPipelineOptions:
    """Internal container for ItemPipelineOptions state."""

    batch_size: int
    dry_run: bool
    full_refresh: bool
    hash_skip_enabled: bool
    hash_bulk_upsert_threshold: int
    incremental_lookback_minutes: int
    configured_since_ts: str | None


@dataclass(frozen=True)
class _ItemIncrementalState:
    """Internal container for ItemIncrementalState state."""

    latest_seen_ts: datetime | None
    watermark_col: str | None
    hash_skipped_count: int
    hash_changed_count: int
    hash_state_enabled: bool
    record_hashes_to_upsert: dict[str, str]


def _compute_item_payload_hash(payload: dict[str, Any]) -> str:
    """Internal helper for compute item payload hash."""
    normalized_payload = normalize_data(payload)
    stable_json = json.dumps(
        normalized_payload,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(stable_json.encode("utf-8")).hexdigest()


def _ensure_item_hash_state_table(connection: Any) -> None:
    """Internal helper for ensure item hash state table."""
    ensure_hash_state_table(connection, _ITEM_HASH_STATE_TABLE)


def _fetch_item_hashes(
    connection: Any,
    record_keys: list[str],
) -> dict[str, str]:
    """Internal helper for fetch item hashes."""
    return fetch_hashes(connection, _ITEM_HASH_STATE_TABLE, record_keys)


def _upsert_item_hashes(
    connection: Any,
    record_hashes: dict[str, str],
    run_id: str,
    bulk_threshold: int,
) -> None:
    """Internal helper for upsert item hashes."""
    if not record_hashes:
        return

    logger = logging.getLogger(__name__)
    row_count = len(record_hashes)
    effective_threshold = max(0, bulk_threshold)
    upsert_started_at = time.perf_counter()

    if row_count <= effective_threshold:
        _upsert_item_hashes_row_mode(connection, record_hashes, run_id)
        elapsed = time.perf_counter() - upsert_started_at
        logger.info(
            (
                "Item hash state upsert completed | mode=row rows=%s "
                "threshold=%s duration=%.2fs"
            ),
            row_count,
            effective_threshold,
            elapsed,
        )
        return

    _upsert_item_hashes_bulk_mode(connection, record_hashes, run_id)
    elapsed = time.perf_counter() - upsert_started_at
    logger.info(
        (
            "Item hash state upsert completed | mode=bulk rows=%s "
            "threshold=%s duration=%.2fs"
        ),
        row_count,
        effective_threshold,
        elapsed,
    )


def _upsert_item_hashes_row_mode(
    connection: Any,
    record_hashes: dict[str, str],
    run_id: str,
) -> None:
    """Internal helper for upsert item hashes row mode."""
    upsert_hash_state_row_mode(
        connection=connection,
        state_table=_ITEM_HASH_STATE_TABLE,
        record_hashes=record_hashes,
        run_id=run_id,
    )


def _upsert_item_hashes_bulk_mode(
    connection: Any,
    record_hashes: dict[str, str],
    run_id: str,
) -> None:
    """Internal helper for upsert item hashes bulk mode."""
    upsert_hash_state_bulk_mode(
        connection=connection,
        record_hashes=record_hashes,
        run_id=run_id,
        spec=HashStateUpsertSpec(
            state_table=_ITEM_HASH_STATE_TABLE,
            stage_table_prefix=(
                f"{APAC_SNOWFLAKE_DATABASE}.{APAC_SNOWFLAKE_SCHEMA}."
                "LS_ITEM_DELTA_HASH_STAGE"
            ),
            log_label="Item",
        ),
    )


def _build_hash_filtered_item_rows(
    source_records: list[dict[str, Any]],
    connection: Any,
) -> tuple[list[dict[str, Any]], dict[str, str], int]:
    """Internal helper for build hash filtered item rows."""
    record_key_to_hash: dict[str, str] = {}
    row_key_pairs: list[tuple[dict[str, Any], str]] = []

    for row in source_records:
        source_payload = _build_item_source_payload(row)
        record_key = str(source_payload.get("externalId") or "").strip()
        if not record_key:
            continue
        payload_hash = _compute_item_payload_hash(source_payload)
        record_key_to_hash[record_key] = payload_hash
        row_key_pairs.append((row, record_key))

    existing_hashes = _fetch_item_hashes(
        connection, list(record_key_to_hash.keys())
    )
    filtered_rows: list[dict[str, Any]] = []
    changed_hashes: dict[str, str] = {}
    skipped_hash_count = 0

    for row, record_key in row_key_pairs:
        payload_hash = record_key_to_hash[record_key]
        if existing_hashes.get(record_key) == payload_hash:
            skipped_hash_count += 1
            continue
        filtered_rows.append(row)
        changed_hashes[record_key] = payload_hash

    return filtered_rows, changed_hashes, skipped_hash_count


def _load_item_source_records(
    context,
    snowflake_client: LightSourceSnowflake,
    connection: Any,
    settings: _ItemPipelineOptions,
) -> _ItemSourceLoadResult:
    """Internal helper for load item source records."""
    if not settings.full_refresh:
        try:
            snowflake_client.ensure_state_table()
            state_since_ts = snowflake_client.get_state_timestamp("item")
            effective_since_ts = _get_effective_since_ts(
                settings.configured_since_ts,
                state_since_ts,
            )
            if (
                effective_since_ts
                and settings.incremental_lookback_minutes > 0
            ):
                effective_since_ts = effective_since_ts - timedelta(
                    minutes=settings.incremental_lookback_minutes
                )
            records, latest_seen_ts, watermark_col = (
                _fetch_rows_with_incremental(
                    connection,
                    ITEM_SQL_PATH,
                    effective_since_ts,
                    full_refresh=False,
                )
            )
            context.log.info(
                (
                    "Item source incremental extraction | rows=%s "
                    "watermark_col=%s since_ts=%s"
                ),
                len(records),
                watermark_col,
                effective_since_ts,
            )
            return _ItemSourceLoadResult(
                records=records,
                latest_seen_ts=latest_seen_ts,
                watermark_col=watermark_col,
            )
        except _ITEM_PIPELINE_FALLBACK_ERRORS as exc:
            context.log.warning(
                (
                    "Falling back to full item source extraction due to "
                    "incremental read issue: %s"
                ),
                exc,
            )

    dataframe = snowflake_client.fetch_data(ITEM_SQL_PATH)
    records = snowflake_client.convert_to_dict(dataframe)
    context.log.info(
        "Item source full extraction | rows=%s",
        len(records),
    )
    return _ItemSourceLoadResult(
        records=records,
        latest_seen_ts=None,
        watermark_col=None,
    )


def _apply_item_hash_gate(
    context,
    connection: Any,
    source_records: list[dict[str, Any]],
    hash_skip_enabled: bool,
) -> _ItemHashGateResult:
    """Internal helper for apply item hash gate."""
    if not hash_skip_enabled or not source_records:
        return _ItemHashGateResult(
            records=source_records,
            record_hashes={},
            hash_skipped_count=0,
            hash_changed_count=0,
            hash_state_enabled=hash_skip_enabled,
        )

    try:
        _ensure_item_hash_state_table(connection)
        records, record_hashes, hash_skipped_count = (
            _build_hash_filtered_item_rows(source_records, connection)
        )
        hash_changed_count = len(record_hashes)
        context.log.info(
            (
                "Item hash gate | candidate_rows=%s hash_skipped=%s "
                "hash_changed=%s"
            ),
            len(source_records),
            hash_skipped_count,
            hash_changed_count,
        )
        return _ItemHashGateResult(
            records=records,
            record_hashes=record_hashes,
            hash_skipped_count=hash_skipped_count,
            hash_changed_count=hash_changed_count,
            hash_state_enabled=True,
        )
    except _ITEM_PIPELINE_FALLBACK_ERRORS as exc:
        context.log.warning(
            "Item hash gate disabled due to state issue: %s",
            exc,
        )
        return _ItemHashGateResult(
            records=source_records,
            record_hashes={},
            hash_skipped_count=0,
            hash_changed_count=0,
            hash_state_enabled=False,
        )


def _persist_item_incremental_state(
    snowflake: SnowflakeResource,
    state: _ItemIncrementalState,
    run_id: str,
    hash_bulk_upsert_threshold: int,
) -> None:
    """Internal helper for persist item incremental state."""
    persistence_started_at = time.perf_counter()
    with snowflake.get_connection() as connection:
        state_snowflake_client = LightSourceSnowflake(connection)
        if state.latest_seen_ts is not None:
            state_snowflake_client.ensure_state_table()
            state_snowflake_client.upsert_state_timestamp(
                entity_name="item",
                last_success_ts_utc=state.latest_seen_ts,
                run_id=run_id,
            )
        if state.hash_state_enabled and state.hash_changed_count:
            _ensure_item_hash_state_table(connection)
            _upsert_item_hashes(
                connection,
                state.record_hashes_to_upsert,
                run_id,
                hash_bulk_upsert_threshold,
            )

    elapsed = time.perf_counter() - persistence_started_at
    logger = logging.getLogger(__name__)
    logger.info(
        (
            "Item incremental state persisted in %.2fs | "
            "watermark_written=%s hash_rows_written=%s"
        ),
        elapsed,
        state.latest_seen_ts is not None,
        state.hash_changed_count if state.hash_state_enabled else 0,
    )


def _parse_item_pipeline_options(
    options: dict[str, Any],
) -> _ItemPipelineOptions:
    """Internal helper for parse item pipeline options."""
    configured_since_ts: str | None = str(
        options.get("since_ts", "") or ""
    ).strip()
    if not configured_since_ts:
        configured_since_ts = None

    return _ItemPipelineOptions(
        batch_size=int(options.get("batch_size", ITEM_BATCH_SIZE)),
        dry_run=bool(options.get("dry_run", False)),
        full_refresh=bool(options.get("full_refresh", False)),
        hash_skip_enabled=bool(options.get("hash_skip_enabled", True)),
        hash_bulk_upsert_threshold=max(
            0, int(options.get("hash_bulk_upsert_threshold", 500))
        ),
        incremental_lookback_minutes=int(
            options.get("incremental_lookback_minutes", 120)
        ),
        configured_since_ts=configured_since_ts,
    )


def _load_item_records_and_state(
    context,
    snowflake: SnowflakeResource,
    settings: _ItemPipelineOptions,
) -> tuple[list[dict[str, Any]], _ItemIncrementalState]:
    """Internal helper for load item records and state."""
    with snowflake.get_connection() as connection:
        snowflake_client = LightSourceSnowflake(connection)
        source_load_result = _load_item_source_records(
            context,
            snowflake_client,
            connection,
            settings,
        )
        hash_gate_result = _apply_item_hash_gate(
            context,
            connection,
            source_load_result.records,
            settings.hash_skip_enabled,
        )

    state = _ItemIncrementalState(
        latest_seen_ts=source_load_result.latest_seen_ts,
        watermark_col=source_load_result.watermark_col,
        hash_skipped_count=hash_gate_result.hash_skipped_count,
        hash_changed_count=hash_gate_result.hash_changed_count,
        hash_state_enabled=hash_gate_result.hash_state_enabled,
        record_hashes_to_upsert=hash_gate_result.record_hashes,
    )
    return hash_gate_result.records, state


def _run_item_sync(
    context,
    source_records: list[dict[str, Any]],
    batch_size: int,
    dry_run: bool,
) -> Any:
    """Internal helper for run item sync."""
    graphql_client = LightSourceItemGraphQL()
    update_record_op = (
        _noop_update_item_record
        if dry_run
        else partial(_update_item_record, graphql_client)
    )
    return sync_lightsource_records(
        context=context,
        entity_name="item",
        records=source_records,
        batch_size=batch_size,
        operations=SyncRecordOperations(
            get_record_key=lambda payload: str(payload["externalId"]),
            build_source_payload=_build_item_source_payload,
            search_record=lambda item_key: safe_api_call(
                lambda: graphql_client.search_item(item_key),
                COMMON_MAX_RETRIES,
                backoff_seconds=COMMON_BACKOFF_SECONDS,
            ),
            build_target_payload=_build_item_target_payload,
            create_record=(
                (lambda payload: None)
                if dry_run
                else lambda payload: safe_api_call(
                    lambda: graphql_client.create_item(payload),
                    COMMON_MAX_RETRIES,
                    backoff_seconds=COMMON_BACKOFF_SECONDS,
                )
            ),
            update_record=update_record_op,
        ),
    )


def _parse_programs(row: dict[str, object]) -> list[str]:
    """Internal helper for parse programs."""
    raw = row.get("programs") or row.get("program")
    parsed = _parse_json_like(raw)
    if isinstance(parsed, list):
        return [str(value).strip() for value in parsed if str(value).strip()]
    if isinstance(raw, str):
        return [
            part.strip() for part in re.split(r"[,;|]", raw) if part.strip()
        ]
    return []


def _parse_item_properties(
    row: dict[str, object],
) -> tuple[list[dict[str, str]], bool]:
    """Internal helper for parse item properties."""
    for key in ("properties", "properties_json", "custom_properties"):
        if key not in row:
            continue
        parsed = _parse_json_like(row.get(key))
        properties: list[dict[str, str]] = []
        if isinstance(parsed, list):
            for entry in parsed:
                if not isinstance(entry, dict):
                    continue
                name = entry.get("name") or entry.get("label")
                value = entry.get("value")
                if name and value is not None:
                    properties.append({"name": str(name), "value": str(value)})
        return properties, True
    return [], False


def _parse_item_subcomponents(
    row: dict[str, object],
) -> tuple[list[dict[str, str]], bool]:
    """Internal helper for parse item subcomponents."""
    for key in (
        "subcomponents",
        "subcomponents_json",
        "bom_subcomponents",
        "bom_components",
    ):
        if key not in row:
            continue
        parsed = _parse_json_like(row.get(key))
        subcomponents: list[dict[str, str]] = []
        if isinstance(parsed, list):
            for entry in parsed:
                if not isinstance(entry, dict):
                    continue
                ext_id = (
                    entry.get("subcomponentExternalId")
                    or entry.get("externalId")
                    or entry.get("sku")
                    or entry.get("num")
                )
                if not ext_id:
                    continue
                output = {"subcomponentExternalId": str(ext_id)}
                if entry.get("quantity") is not None:
                    output["quantity"] = str(entry["quantity"])
                subcomponents.append(output)
        return subcomponents, True
    return [], False


def _build_properties_from_columns(
    row: dict[str, object],
    columns: list[str],
) -> tuple[list[dict[str, str]], bool]:
    """Internal helper for build properties from columns."""
    if not columns:
        return [], False
    properties: list[dict[str, str]] = []
    for column in columns:
        key = column.lower().strip()
        if not key:
            continue
        value = row.get(key)
        if value is None:
            continue
        value_str = str(value).strip()
        if not value_str:
            continue
        properties.append({"name": column, "value": value_str})
    return properties, True


def _item_identity(row: dict[str, object]) -> tuple[str, str, str]:
    """Internal helper for item identity."""
    external_id = row.get("sku") or row.get("item_key_sk") or row.get("upc")
    part_num = row.get("sku") or row.get("club_sku") or row.get("upc")
    part_name = (
        row.get("item_long_description")
        or row.get("item_description")
        or row.get("description")
        or row.get("item_type_description")
        or row.get("master_item")
        or part_num
    )
    identity = (
        str(external_id).strip() if external_id is not None else "",
        str(part_num).strip() if part_num is not None else "",
        str(part_name).strip() if part_name is not None else "",
    )
    if not identity[0]:
        raise ValueError("Missing item external ID")
    if not identity[1]:
        raise ValueError("Missing item part number")
    if not identity[2]:
        raise ValueError("Missing item name")
    return identity


def _compose_item_notes(row: dict[str, object]) -> str | None:
    """Internal helper for composing notes from key descriptive source fields."""
    note_candidates = [
        row.get("item_long_description"),
        row.get("item_description"),
        row.get("item_type_description"),
        row.get("master_item"),
        row.get("item_category"),
    ]

    notes_parts: list[str] = []
    seen_values: set[str] = set()
    for value in note_candidates:
        if value is None:
            continue
        normalized = str(value).strip()
        lowered = normalized.lower()
        if not normalized or lowered in seen_values:
            continue
        seen_values.add(lowered)
        notes_parts.append(normalized)

    if not notes_parts:
        return None
    return " | ".join(notes_parts)


def _source_item_properties(
    row: dict[str, object],
    custom_property_columns: list[str],
) -> tuple[list[dict[str, str]], bool]:
    """Internal helper for source item properties."""
    properties, provided = _parse_item_properties(row)
    if provided:
        return properties, provided
    return _build_properties_from_columns(row, custom_property_columns)


def _item_programs(row: dict[str, object], append_category: bool) -> list[str]:
    """Internal helper for item programs."""
    item_category = str(row.get("item_category") or "").strip()
    programs = [item_category] if append_category and item_category else []
    programs.extend(_parse_programs(row))
    deduped_programs: list[str] = []
    seen_programs: set[str] = set()
    for program in programs:
        normalized = program.strip()
        lowered = normalized.lower()
        if normalized and lowered not in seen_programs:
            seen_programs.add(lowered)
            deduped_programs.append(normalized)
    return deduped_programs


def map_item_row_to_ls_input(
    row: dict[str, object],
    custom_property_columns: list[str],
    append_item_category_program: bool,
) -> dict[str, Any]:
    """Map a Snowflake item row into the LightSource item payload."""
    normalized_row = _normalize_row(row)
    external_id, part_num, part_name = _item_identity(normalized_row)
    item_category = str(normalized_row.get("item_category") or "").strip()
    category = item_category or "GENERAL"
    source_properties, source_properties_provided = _source_item_properties(
        normalized_row,
        custom_property_columns,
    )
    source_subcomponents, source_subcomponents_provided = (
        _parse_item_subcomponents(normalized_row)
    )
    return {
        "externalId": external_id,
        "num": part_num,
        "name": part_name,
        "category": category,
        "fileExternalIds": [],
        "measure": "COUNT",
        "defaultUnit": "COUNT_EACH",
        "programs": _item_programs(
            normalized_row, append_item_category_program
        ),
        "notes": _compose_item_notes(normalized_row),
        "_source_properties": source_properties,
        "_source_properties_provided": source_properties_provided,
        "_source_subcomponents": source_subcomponents,
        "_source_subcomponents_provided": source_subcomponents_provided,
    }


def _build_item_source_payload(row: dict[str, Any]) -> dict[str, Any]:
    """Internal helper for build item source payload."""
    mapped = map_item_row_to_ls_input(
        row,
        COMMON_FALLBACK_CUSTOM_PROPERTY_COLUMNS,
        True,
    )
    payload = {
        key: value for key, value in mapped.items() if not key.startswith("_")
    }
    properties = list(mapped.get("_source_properties", []))
    if not any(
        str(p.get("name") or "").lower() == "source" for p in properties
    ):
        properties.append({"name": "source", "value": "snowflake"})
    payload["properties"] = properties
    payload["subcomponents"] = mapped.get("_source_subcomponents", [])
    return payload


def _build_item_target_payload(item: dict[str, Any]) -> dict[str, Any]:
    """Internal helper for build item target payload."""
    revision = item.get("latestRevision", {})
    properties = []
    for edge in revision.get("customProperties", {}).get("edges", []):
        node = edge.get("node", {})
        metadata = node.get("propertyMetadata", {})
        value = node.get("stringValue")
        if value is None and node.get("numberValue") is not None:
            value = str(node.get("numberValue"))
        if metadata.get("name") and value is not None:
            properties.append({"name": metadata["name"], "value": str(value)})

    subcomponents = []
    for edge in revision.get("activeSubcomponents", {}).get("edges", []):
        node = edge.get("node", {})
        child_external_id = (
            node.get("childPartRevision", {}).get("part", {}).get("externalId")
        )
        if not child_external_id:
            continue
        entry = {"subcomponentExternalId": str(child_external_id)}
        if node.get("quantity") is not None:
            entry["quantity"] = str(node.get("quantity"))
        subcomponents.append(entry)

    return {
        "externalId": item.get("externalId"),
        "name": revision.get("name"),
        "num": revision.get("num"),
        "notes": revision.get("notes"),
        "measure": revision.get("quantityType"),
        "defaultUnit": revision.get("quantityPreferredUnit"),
        "category": item.get("category", {}).get("name"),
        "programs": [
            edge.get("node", {}).get("name")
            for edge in item.get("programs", {}).get("edges", [])
            if edge.get("node", {}).get("name")
        ],
        "properties": properties,
        "subcomponents": subcomponents,
        "fileExternalIds": [],
    }


def _noop_update_item_record(
    _record_key: str,
    _target_record: dict[str, Any],
    _source_payload: dict[str, Any],
    _mismatch_payload: dict[str, Any],
) -> None:
    """Internal helper for noop update item record."""
    return None


def _update_item_record(
    graphql_client: LightSourceItemGraphQL,
    record_key: str,
    target_record: dict[str, Any],
    _source_payload: dict[str, Any],
    mismatch_payload: dict[str, Any],
) -> None:
    """Internal helper for update item record."""
    safe_api_call(
        lambda: graphql_client.update_item(
            str(target_record.get("id") or record_key),
            {
                **mismatch_payload,
                "__existing_item": target_record,
            },
        ),
        COMMON_MAX_RETRIES,
        backoff_seconds=COMMON_BACKOFF_SECONDS,
    )


@asset(
    name="lightsource_item_delta_sync",
    group_name=GROUP_NAME,
    config_schema=ITEM_PIPELINE_CONFIG,
)
def lightsource_item_pipeline(
    context,
    snowflake: SnowflakeResource,
) -> MaterializeResult:
    """Synchronize item records from Snowflake to LightSource with delta updates."""
    started_at = time.perf_counter()
    settings = _parse_item_pipeline_options(context.op_config or {})
    source_records, incremental_state = _load_item_records_and_state(
        context,
        snowflake,
        settings,
    )

    sync_stats = _run_item_sync(
        context,
        source_records,
        settings.batch_size,
        settings.dry_run,
    )
    context.log.info(
        (
            "Item record sync loop finished | processed=%s inserted=%s "
            "updated=%s skipped=%s failed=%s"
        ),
        sync_stats.processed,
        sync_stats.inserted,
        sync_stats.updated,
        sync_stats.skipped,
        sync_stats.failed,
    )

    if not settings.dry_run and sync_stats.failed == 0:
        context.log.info(
            (
                "Persisting item incremental state | watermark_present=%s "
                "hash_state_enabled=%s hash_rows=%s"
            ),
            incremental_state.latest_seen_ts is not None,
            incremental_state.hash_state_enabled,
            incremental_state.hash_changed_count,
        )
        _persist_item_incremental_state(
            snowflake,
            incremental_state,
            run_id=context.run_id,
            hash_bulk_upsert_threshold=settings.hash_bulk_upsert_threshold,
        )

    duration_seconds = round(time.perf_counter() - started_at, 3)
    context.log.info(
        (
            "LightSource item sync completed | processed=%s inserted=%s "
            "updated=%s skipped=%s failed=%s hash_skipped=%s dry_run=%s"
        ),
        sync_stats.processed,
        sync_stats.inserted,
        sync_stats.updated,
        sync_stats.skipped,
        sync_stats.failed,
        incremental_state.hash_skipped_count,
        settings.dry_run,
    )
    result = build_sync_materialize_result(
        sql_path=ITEM_SQL_PATH,
        sync_stats=sync_stats,
        duration_seconds=duration_seconds,
        dry_run=settings.dry_run,
    )
    metadata = dict(result.metadata or {})
    metadata["hash_skipped_count"] = incremental_state.hash_skipped_count
    metadata["hash_changed_count"] = incremental_state.hash_changed_count
    if incremental_state.watermark_col:
        metadata["watermark_column"] = incremental_state.watermark_col
    return MaterializeResult(metadata=metadata)
