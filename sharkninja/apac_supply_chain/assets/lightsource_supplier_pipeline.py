"""Dagster asset for delta-based LightSource supplier synchronization."""

from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from dataclasses import dataclass
from functools import partial
from typing import Any, Optional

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
    COMMON_MAX_RETRIES,
    SUPPLIER_BATCH_SIZE,
    SUPPLIER_DISPLAY_NAME_COLUMNS,
    SUPPLIER_EXCLUDED_CUSTOM_PROPERTY_COLUMNS,
    SUPPLIER_EXCLUDED_CUSTOM_PROPERTY_KEYWORDS,
    SUPPLIER_EXTERNAL_ID_COLUMNS,
    SUPPLIER_FOUNDED_YEAR_COLUMNS,
    SUPPLIER_INDUSTRY_COLUMNS,
    SUPPLIER_SIZE_COLUMNS,
    SUPPLIER_SPECIALTIES_COLUMNS,
    SUPPLIER_SQL_PATH,
    SUPPLIER_STATUS_COLUMNS,
    SUPPLIER_WEBSITE_COLUMNS,
)
from sharkninja.apac_supply_chain.resources.lightsource_hash_state import (
    HashStateUpsertSpec,
    ensure_hash_state_table,
    fetch_hashes,
    upsert_hash_state_bulk_mode,
)
from sharkninja.apac_supply_chain.resources.lightsource_snowflake import (
    LightSourceSnowflake,
)
from sharkninja.apac_supply_chain.resources.lightsource_supplier_graphql import (
    LightSourceSupplierGraphQL,
)
from sharkninja.apac_supply_chain.resources.lightsource_util import (
    SyncRecordOperations,
    _column_to_label,
    _first_present,
    _normalize_row,
    build_sync_materialize_result,
    normalize_data,
    safe_api_call,
    sync_lightsource_records,
)

SUPPLIER_PIPELINE_CONFIG = {
    "batch_size": Field(
        int, is_required=False, default_value=SUPPLIER_BATCH_SIZE
    ),
    "dry_run": Field(bool, is_required=False, default_value=False),
    "hash_skip_enabled": Field(bool, is_required=False, default_value=True),
}

_SUPPLIER_HASH_STATE_TABLE = (
    f"{APAC_SNOWFLAKE_DATABASE}.{APAC_SNOWFLAKE_SCHEMA}."
    "LS_SUPPLIER_DELTA_HASH_STATE"
)
_SUPPLIER_PIPELINE_FALLBACK_ERRORS = (
    SnowflakeError,
    ValueError,
    TypeError,
    KeyError,
    AttributeError,
    RuntimeError,
)
_SUPPLIER_MULTI_VALUE_CUSTOM_PROPERTY_LABELS = {
    _column_to_label("product_name"),
    _column_to_label("subcontractor_name"),
    _column_to_label("major_product"),
    _column_to_label("major_product_description"),
}
_SUPPLIER_MULTI_VALUE_KNOWN_PROPERTY_VARIANTS = {"SPECIALTIES"}


def _normalize_multivalue_tokens(value: str) -> list[str]:
    """Internal helper for normalize multivalue tokens."""
    return [
        token.strip() for token in str(value or "").split("|") if token.strip()
    ]


def _merge_multivalue_text(existing_value: str, incoming_value: str) -> str:
    """Internal helper for merge multivalue text."""
    values = {
        *(_normalize_multivalue_tokens(existing_value)),
        *(_normalize_multivalue_tokens(incoming_value)),
    }
    return " | ".join(sorted(values, key=str.casefold))


def _merge_supplier_custom_properties(
    existing_properties: list[dict[str, str]],
    incoming_properties: list[dict[str, str]],
) -> list[dict[str, str]]:
    """Internal helper for merge supplier custom properties."""
    merged: dict[str, dict[str, str]] = {}

    def _merge_property(prop: dict[str, str]) -> None:
        """Internal helper for merge property."""
        label = str(prop.get("label") or "").strip()
        value = str(prop.get("value") or "").strip()
        if not label:
            return

        key = label.casefold()
        existing = merged.get(key)
        if not existing:
            merged[key] = {"label": label, "value": value}
            return

        if label in _SUPPLIER_MULTI_VALUE_CUSTOM_PROPERTY_LABELS:
            existing["value"] = _merge_multivalue_text(
                str(existing.get("value") or ""),
                value,
            )
            return

        if not str(existing.get("value") or "") and value:
            existing["value"] = value

    for property_item in existing_properties:
        _merge_property(property_item)
    for property_item in incoming_properties:
        _merge_property(property_item)

    return sorted(
        merged.values(),
        key=lambda prop: str(prop.get("label") or "").casefold(),
    )


def _merge_supplier_known_properties(
    existing_properties: list[dict[str, str]],
    incoming_properties: list[dict[str, str]],
) -> list[dict[str, str]]:
    """Internal helper for merge supplier known properties."""
    merged: dict[str, dict[str, str]] = {}

    def _merge_property(prop: dict[str, str]) -> None:
        """Internal helper for merge property."""
        variant = str(prop.get("known_property_variant") or "").upper().strip()
        value = str(prop.get("value") or "").strip()
        if not variant:
            return

        existing = merged.get(variant)
        if not existing:
            merged[variant] = {
                "known_property_variant": variant,
                "value": value,
            }
            return

        if variant in _SUPPLIER_MULTI_VALUE_KNOWN_PROPERTY_VARIANTS:
            existing["value"] = _merge_multivalue_text(
                str(existing.get("value") or ""),
                value,
            )
            return

        if not str(existing.get("value") or "") and value:
            existing["value"] = value

    for property_item in existing_properties:
        _merge_property(property_item)
    for property_item in incoming_properties:
        _merge_property(property_item)

    return sorted(
        merged.values(),
        key=lambda prop: str(
            prop.get("known_property_variant") or ""
        ).casefold(),
    )


def _merge_supplier_contacts(
    existing_contacts: list[dict[str, str]],
    incoming_contacts: list[dict[str, str]],
) -> list[dict[str, str]]:
    """Internal helper for merge supplier contacts."""
    deduped_contacts: dict[tuple[str, str], dict[str, str]] = {}

    for contact in [*existing_contacts, *incoming_contacts]:
        key = _contact_merge_identity_key(contact)
        existing_contact = deduped_contacts.get(key)
        if not existing_contact:
            deduped_contacts[key] = {
                field: str(value).strip()
                for field, value in contact.items()
                if str(value).strip()
            }
            continue

        preferred_email = _prefer_contact_email(
            str(existing_contact.get("email") or ""),
            str(contact.get("email") or ""),
        )
        if preferred_email:
            existing_contact["email"] = preferred_email

        for field in ("display_name", "phone", "title"):
            value = str(contact.get(field) or "").strip()
            if value and not existing_contact.get(field):
                existing_contact[field] = value

    return sorted(
        deduped_contacts.values(),
        key=lambda contact: (
            str(contact.get("display_name") or "").casefold(),
            _normalize_contact_email(str(contact.get("email") or "")),
        ),
    )


def _merge_supplier_payloads(
    existing_payload: dict[str, Any],
    incoming_payload: dict[str, Any],
) -> dict[str, Any]:
    """Internal helper for merge supplier payloads."""
    existing_payload["custom_properties"] = _merge_supplier_custom_properties(
        list(existing_payload.get("custom_properties") or []),
        list(incoming_payload.get("custom_properties") or []),
    )
    existing_payload["known_properties"] = _merge_supplier_known_properties(
        list(existing_payload.get("known_properties") or []),
        list(incoming_payload.get("known_properties") or []),
    )
    existing_payload["contacts"] = _merge_supplier_contacts(
        list(existing_payload.get("contacts") or []),
        list(incoming_payload.get("contacts") or []),
    )
    return existing_payload


def _map_supplier_inputs(
    context,
    source_records: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Internal helper for map supplier inputs."""
    payloads_by_external_id: dict[str, dict[str, Any]] = {}

    for row in source_records:
        payload = map_supplier_row_to_ls_input(row)
        external_id = str(payload.get("external_id") or "").strip()
        if not external_id:
            continue

        existing_payload = payloads_by_external_id.get(external_id)
        if existing_payload is None:
            payloads_by_external_id[external_id] = payload
            continue
        payloads_by_external_id[external_id] = _merge_supplier_payloads(
            existing_payload,
            payload,
        )

    aggregated_payloads = [
        payloads_by_external_id[key]
        for key in sorted(payloads_by_external_id.keys(), key=str.casefold)
    ]
    context.log.info(
        "Aggregated supplier rows into distinct suppliers | rows=%s suppliers=%s",
        len(source_records),
        len(aggregated_payloads),
    )
    return aggregated_payloads


def _compute_supplier_payload_hash(payload: dict[str, Any]) -> str:
    """Internal helper for compute supplier payload hash."""
    normalized_payload = normalize_data(payload)
    stable_json = json.dumps(
        normalized_payload,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(stable_json.encode("utf-8")).hexdigest()


def _ensure_supplier_hash_state_table(connection: Any) -> None:
    """Internal helper for ensure supplier hash state table."""
    ensure_hash_state_table(connection, _SUPPLIER_HASH_STATE_TABLE)


def _fetch_supplier_hashes(
    connection: Any,
    record_keys: list[str],
) -> dict[str, str]:
    """Internal helper for fetch supplier hashes."""
    return fetch_hashes(connection, _SUPPLIER_HASH_STATE_TABLE, record_keys)


def _build_hash_filtered_supplier_rows(
    supplier_payloads: list[dict[str, Any]],
    connection: Any,
) -> tuple[list[dict[str, Any]], dict[str, str], int]:
    """Internal helper for build hash filtered supplier rows."""
    record_key_to_hash: dict[str, str] = {}
    payload_key_pairs: list[tuple[dict[str, Any], str]] = []

    for payload in supplier_payloads:
        record_key = str(payload.get("external_id") or "").strip()
        if not record_key:
            continue
        payload_hash = _compute_supplier_payload_hash(payload)
        record_key_to_hash[record_key] = payload_hash
        payload_key_pairs.append((payload, record_key))

    existing_hashes = _fetch_supplier_hashes(
        connection,
        list(record_key_to_hash.keys()),
    )
    filtered_rows: list[dict[str, Any]] = []
    changed_hashes: dict[str, str] = {}
    skipped_hash_count = 0

    for payload, record_key in payload_key_pairs:
        payload_hash = record_key_to_hash[record_key]
        if existing_hashes.get(record_key) == payload_hash:
            skipped_hash_count += 1
            continue
        filtered_rows.append(payload)
        changed_hashes[record_key] = payload_hash

    return filtered_rows, changed_hashes, skipped_hash_count


@dataclass(frozen=True)
class _SupplierHashLoadResult:
    """Internal container for SupplierHashLoadResult state."""

    records: list[dict[str, Any]]
    hash_state_enabled: bool
    hash_changed_count: int
    hash_skipped_count: int
    supplier_hashes_to_upsert: dict[str, str]


def _load_supplier_records_and_state(
    context,
    snowflake: SnowflakeResource,
    hash_skip_enabled: bool,
) -> _SupplierHashLoadResult:
    """Internal helper for load supplier records and state."""
    with snowflake.get_connection() as connection:
        snowflake_client = LightSourceSnowflake(connection)
        dataframe = snowflake_client.fetch_data(SUPPLIER_SQL_PATH)
        source_records = snowflake_client.convert_to_dict(dataframe)
        supplier_payloads = _map_supplier_inputs(context, source_records)
        if not hash_skip_enabled or not supplier_payloads:
            return _SupplierHashLoadResult(
                records=supplier_payloads,
                hash_state_enabled=hash_skip_enabled,
                hash_changed_count=0,
                hash_skipped_count=0,
                supplier_hashes_to_upsert={},
            )

        try:
            _ensure_supplier_hash_state_table(connection)
            (
                filtered_records,
                supplier_hashes_to_upsert,
                hash_skipped_count,
            ) = _build_hash_filtered_supplier_rows(
                supplier_payloads,
                connection,
            )
            hash_changed_count = len(supplier_hashes_to_upsert)
            context.log.info(
                (
                    "Supplier hash gate | candidate_rows=%s hash_skipped=%s "
                    "hash_changed=%s"
                ),
                len(dataframe),
                hash_skipped_count,
                hash_changed_count,
            )
            return _SupplierHashLoadResult(
                records=filtered_records,
                hash_state_enabled=True,
                hash_changed_count=hash_changed_count,
                hash_skipped_count=hash_skipped_count,
                supplier_hashes_to_upsert=supplier_hashes_to_upsert,
            )
        except _SUPPLIER_PIPELINE_FALLBACK_ERRORS as exc:
            context.log.warning(
                "Supplier hash gate disabled due to state issue: %s",
                exc,
            )
            return _SupplierHashLoadResult(
                records=supplier_payloads,
                hash_state_enabled=False,
                hash_changed_count=0,
                hash_skipped_count=0,
                supplier_hashes_to_upsert={},
            )


def _run_supplier_sync(
    context,
    source_records: list[dict[str, Any]],
    batch_size: int,
    dry_run: bool,
    graphql_client: LightSourceSupplierGraphQL,
) -> Any:
    """Internal helper for run supplier sync."""
    update_record_op = (
        _noop_update_supplier_record
        if dry_run
        else partial(_update_supplier_record, graphql_client)
    )
    return sync_lightsource_records(
        context=context,
        entity_name="supplier",
        records=source_records,
        batch_size=batch_size,
        operations=SyncRecordOperations(
            get_record_key=lambda payload: str(payload["external_id"]),
            build_source_payload=lambda payload: payload,
            search_record=lambda supplier_key: safe_api_call(
                lambda: graphql_client.search_supplier(supplier_key),
                COMMON_MAX_RETRIES,
                backoff_seconds=COMMON_BACKOFF_SECONDS,
            ),
            build_target_payload=_build_supplier_target_payload,
            create_record=(
                (lambda payload: None)
                if dry_run
                else lambda payload: _create_supplier_record(
                    graphql_client,
                    payload,
                )
            ),
            update_record=update_record_op,
        ),
    )


def _persist_supplier_hash_state(
    snowflake: SnowflakeResource,
    run_id: str,
    hash_state_enabled: bool,
    hash_changed_count: int,
    supplier_hashes_to_upsert: dict[str, str],
) -> None:
    """Internal helper for persist supplier hash state."""
    if not hash_state_enabled or not hash_changed_count:
        return

    hash_persist_started_at = time.perf_counter()
    with snowflake.get_connection() as connection:
        upsert_hash_state_bulk_mode(
            connection=connection,
            record_hashes=supplier_hashes_to_upsert,
            run_id=run_id,
            spec=HashStateUpsertSpec(
                state_table=_SUPPLIER_HASH_STATE_TABLE,
                stage_table_prefix=(
                    f"{APAC_SNOWFLAKE_DATABASE}.{APAC_SNOWFLAKE_SCHEMA}."
                    "LS_SUPPLIER_DELTA_HASH_STAGE"
                ),
                log_label="Supplier",
            ),
        )

    logging.getLogger(__name__).info(
        "Supplier hash state persisted | mode=bulk rows=%s duration=%.2fs",
        hash_changed_count,
        time.perf_counter() - hash_persist_started_at,
    )


def _is_excluded_supplier_custom_property(column_name: str) -> bool:
    """Internal helper for is excluded supplier custom property."""
    normalized = column_name.lower().strip()
    if normalized in SUPPLIER_EXCLUDED_CUSTOM_PROPERTY_COLUMNS:
        return True
    return any(
        keyword in normalized
        for keyword in SUPPLIER_EXCLUDED_CUSTOM_PROPERTY_KEYWORDS
    )


def _founded_year(value: Optional[str]) -> Optional[str]:
    """Internal helper for founded year."""
    if not value:
        return None
    match = re.search(r"\b(\d{4})\b", value)
    return match.group(1) if match else None


def _supplier_known_properties(row: dict[str, object]) -> list[dict[str, str]]:
    """Internal helper for supplier known properties."""
    known_properties: list[dict[str, str]] = []
    mappings = (
        ("WEBSITE", _first_present(row, SUPPLIER_WEBSITE_COLUMNS)),
        ("INDUSTRY", _first_present(row, SUPPLIER_INDUSTRY_COLUMNS)),
        ("STATUS", _first_present(row, SUPPLIER_STATUS_COLUMNS)),
        (
            "FOUNDED_YEAR",
            _founded_year(_first_present(row, SUPPLIER_FOUNDED_YEAR_COLUMNS)),
        ),
        ("SIZE", _first_present(row, SUPPLIER_SIZE_COLUMNS)),
        ("SPECIALTIES", _first_present(row, SUPPLIER_SPECIALTIES_COLUMNS)),
    )
    for variant, value in mappings:
        if value:
            known_properties.append(
                {"known_property_variant": variant, "value": value}
            )
    return known_properties


def _build_supplier_contact(
    row: dict[str, object],
    *,
    name_columns: tuple[str, ...],
    email_columns: tuple[str, ...],
    phone_columns: tuple[str, ...],
    title_columns: tuple[str, ...],
) -> Optional[dict[str, str]]:
    """Internal helper for build supplier contact."""
    name = _first_present(row, name_columns)
    email = _first_present(row, email_columns)
    if not name and not email:
        return None

    contact: dict[str, str] = {}
    if name:
        contact["display_name"] = name
    if email:
        contact["email"] = email
    phone = _first_present(row, phone_columns)
    if phone:
        contact["phone"] = phone
    title = _first_present(row, title_columns)
    if title:
        contact["title"] = title
    return contact


def _normalize_contact_email(email: str) -> str:
    """Internal helper for normalize contact email."""
    return str(email or "").strip().lower()


def _normalize_contact_email_identity(email: str) -> str:
    """Internal helper for normalize contact email identity."""
    normalized_email = _normalize_contact_email(email)
    if "@" not in normalized_email:
        return normalized_email
    local_part, domain = normalized_email.split("@", 1)
    if domain.startswith("test-"):
        domain = domain[5:]
    return f"{local_part}@{domain}"


def _is_test_prefixed_email(email: str) -> bool:
    """Internal helper for is test prefixed email."""
    normalized_email = _normalize_contact_email(email)
    if "@" not in normalized_email:
        return False
    _, domain = normalized_email.split("@", 1)
    return domain.startswith("test-")


def _prefer_contact_email(existing_email: str, candidate_email: str) -> str:
    """Internal helper for prefer contact email."""
    existing = _normalize_contact_email(existing_email)
    candidate = _normalize_contact_email(candidate_email)
    if not existing:
        return candidate_email
    if not candidate:
        return existing_email
    if _normalize_contact_email_identity(
        existing
    ) != _normalize_contact_email_identity(candidate):
        return existing_email
    if _is_test_prefixed_email(existing) and not _is_test_prefixed_email(
        candidate
    ):
        return candidate_email
    return existing_email


def _contact_merge_identity_key(contact: dict[str, str]) -> tuple[str, str]:
    """Internal helper for contact merge identity key."""
    name = str(contact.get("display_name") or "").strip().lower()
    phone = str(contact.get("phone") or "").strip().lower()
    if name or phone:
        return name, phone
    normalized_email = _normalize_contact_email_identity(
        str(contact.get("email") or "")
    )
    return normalized_email, ""


def _supplier_contacts(row: dict[str, object]) -> list[dict[str, str]]:
    """Internal helper for supplier contacts."""
    contact_candidates = (
        (
            ("contact_name",),
            ("contact_email",),
            ("contact_mobile_phone", "contact_telephone"),
            ("contact_position",),
        ),
        (
            ("business_representative_name",),
            ("business_representative_mail",),
            ("business_representative_phone",),
            ("business_manager_position",),
        ),
        (
            ("business_manager_name",),
            ("business_manager_email",),
            ("business_manager_phone",),
            ("business_manager_position",),
        ),
        (
            ("finance_manager_name",),
            ("finance_manager_email",),
            ("finance_manager_phone",),
            ("finance_manager_position",),
        ),
        (
            ("legal_representative_name",),
            ("legal_representative_email",),
            ("legal_representative_phone",),
            ("legal_representative_position",),
        ),
    )

    contacts: list[dict[str, str]] = []
    for (
        name_columns,
        email_columns,
        phone_columns,
        title_columns,
    ) in contact_candidates:
        contact = _build_supplier_contact(
            row,
            name_columns=name_columns,
            email_columns=email_columns,
            phone_columns=phone_columns,
            title_columns=title_columns,
        )
        if contact:
            contacts.append(contact)

    deduped_contacts: dict[tuple[str, str], dict[str, str]] = {}
    for contact in contacts:
        key = _contact_merge_identity_key(contact)
        existing_contact = deduped_contacts.get(key)
        if not existing_contact:
            deduped_contacts[key] = {
                field: str(value).strip()
                for field, value in contact.items()
                if str(value).strip()
            }
            continue

        preferred_email = _prefer_contact_email(
            str(existing_contact.get("email") or ""),
            str(contact.get("email") or ""),
        )
        if preferred_email:
            existing_contact["email"] = preferred_email

        for field in ("display_name", "phone", "title"):
            value = str(contact.get(field) or "").strip()
            if value and not existing_contact.get(field):
                existing_contact[field] = value

    return sorted(
        deduped_contacts.values(),
        key=lambda contact: (
            str(contact.get("display_name") or "").casefold(),
            _normalize_contact_email(str(contact.get("email") or "")),
        ),
    )


def map_supplier_row_to_ls_input(row: dict[str, object]) -> dict[str, object]:
    """Map a Snowflake supplier row into the LightSource supplier payload."""
    normalized_row = _normalize_row(row)
    external_id = _first_present(normalized_row, SUPPLIER_EXTERNAL_ID_COLUMNS)
    display_name = _first_present(
        normalized_row, SUPPLIER_DISPLAY_NAME_COLUMNS
    )

    if not external_id:
        raise ValueError("Missing supplier external ID")
    if not display_name:
        raise ValueError("Missing supplier display name")

    custom_properties: list[dict[str, str]] = []
    for column_name, value in normalized_row.items():
        if _is_excluded_supplier_custom_property(column_name):
            continue
        if value is None:
            continue
        value_str = str(value).strip()
        if not value_str:
            continue
        custom_properties.append(
            {"label": _column_to_label(column_name), "value": value_str}
        )
    if not any(
        str(p.get("label") or "").lower() == "source"
        for p in custom_properties
    ):
        custom_properties.append({"label": "source", "value": "snowflake"})

    return {
        "external_id": str(external_id),
        "display_name": str(display_name),
        "custom_properties": custom_properties,
        "known_properties": _supplier_known_properties(normalized_row),
        "contacts": _supplier_contacts(normalized_row),
    }


def _build_supplier_target_payload(supplier: dict[str, Any]) -> dict[str, Any]:
    """Internal helper for build supplier target payload."""
    return {
        "external_id": supplier.get("externalId"),
        "display_name": supplier.get("displayName"),
        "custom_properties": [
            {
                "label": edge.get("node", {}).get("label"),
                "value": edge.get("node", {}).get("value"),
            }
            for edge in supplier.get("properties", {}).get("edges", [])
            if edge.get("node", {}).get("label")
        ],
        "known_properties": [
            {
                "known_property_variant": entry.get("knownPropertyVariant"),
                "value": entry.get("value"),
            }
            for entry in supplier.get("knownProperties", [])
            if entry.get("knownPropertyVariant")
        ],
        "contacts": [
            {
                "display_name": edge.get("node", {}).get("displayName"),
                "email": edge.get("node", {}).get("email"),
                "phone": edge.get("node", {}).get("phone"),
                "title": edge.get("node", {}).get("title"),
            }
            for edge in supplier.get("searchContacts", {}).get("edges", [])
            if edge.get("node", {}).get("id")
        ],
    }


def _create_supplier_record(
    graphql_client: LightSourceSupplierGraphQL,
    payload: dict[str, Any],
) -> None:
    """Internal helper for create supplier record."""
    safe_api_call(
        lambda: graphql_client.create_supplier(payload),
        COMMON_MAX_RETRIES,
        backoff_seconds=COMMON_BACKOFF_SECONDS,
    )


def _update_supplier_record(
    graphql_client: LightSourceSupplierGraphQL,
    record_key: str,
    target_record: dict[str, Any],
    _source_payload: dict[str, Any],
    mismatch_payload: dict[str, Any],
) -> None:
    """Internal helper for update supplier record."""
    safe_api_call(
        lambda: graphql_client.update_supplier(
            str(target_record.get("id") or record_key),
            {
                "display_name": _source_payload["display_name"],
                "external_id": _source_payload["external_id"],
                **mismatch_payload,
                "__existing_supplier": target_record,
            },
        ),
        COMMON_MAX_RETRIES,
        backoff_seconds=COMMON_BACKOFF_SECONDS,
    )


def _noop_update_supplier_record(
    _record_key: str,
    _target_record: dict[str, Any],
    _source_payload: dict[str, Any],
    _mismatch_payload: dict[str, Any],
) -> None:
    """Internal helper for noop update supplier record."""
    return None


@asset(
    name="lightsource_supplier_delta_sync",
    group_name=GROUP_NAME,
    config_schema=SUPPLIER_PIPELINE_CONFIG,
)
def lightsource_supplier_pipeline(
    context,
    snowflake: SnowflakeResource,
) -> MaterializeResult:
    """Synchronize supplier records from Snowflake to LightSource with delta updates."""
    started_at = time.perf_counter()
    options = context.op_config or {}
    batch_size = int(options.get("batch_size", SUPPLIER_BATCH_SIZE))
    dry_run = bool(options.get("dry_run", False))
    hash_skip_enabled = bool(options.get("hash_skip_enabled", True))
    load_result = _load_supplier_records_and_state(
        context,
        snowflake,
        hash_skip_enabled,
    )

    graphql_client = LightSourceSupplierGraphQL()
    sync_stats = _run_supplier_sync(
        context,
        load_result.records,
        batch_size,
        dry_run,
        graphql_client,
    )

    if not dry_run and sync_stats.failed == 0:
        _persist_supplier_hash_state(
            snowflake,
            context.run_id,
            load_result.hash_state_enabled,
            load_result.hash_changed_count,
            load_result.supplier_hashes_to_upsert,
        )

    duration_seconds = round(time.perf_counter() - started_at, 3)
    context.log.info(
        (
            "LightSource supplier sync completed | processed=%s inserted=%s "
            "updated=%s skipped=%s failed=%s hash_skipped=%s dry_run=%s"
        ),
        sync_stats.processed,
        sync_stats.inserted,
        sync_stats.updated,
        sync_stats.skipped,
        sync_stats.failed,
        load_result.hash_skipped_count,
        dry_run,
    )
    result = build_sync_materialize_result(
        sql_path=SUPPLIER_SQL_PATH,
        sync_stats=sync_stats,
        duration_seconds=duration_seconds,
        dry_run=dry_run,
    )
    metadata = dict(result.metadata or {})
    metadata["hash_skipped_count"] = load_result.hash_skipped_count
    metadata["hash_changed_count"] = load_result.hash_changed_count
    return MaterializeResult(metadata=metadata)
