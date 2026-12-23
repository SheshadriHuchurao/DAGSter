"""Flatten LightSource CBOM payloads into Snowflake landing structures."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import pandas as pd

from sharkninja.apac_supply_chain.light_source_constant import (
    CBOM_EDGE_COLUMNS,
    CBOM_EDGE_TABLE,
    CBOM_HIERARCHY_COLUMNS,
    CBOM_HIERARCHY_TABLE,
    CBOM_PART_COLUMNS,
    CBOM_PART_TABLE,
    CBOM_PROPERTY_COLUMNS,
    CBOM_PROPERTY_TABLE,
    CBOM_RAW_COLUMNS,
    CBOM_RAW_TABLE,
    CBOM_REVISION_COLUMNS,
    CBOM_REVISION_DIFF_COLUMNS,
    CBOM_REVISION_DIFF_TABLE,
    CBOM_REVISION_TABLE,
)
from sharkninja.apac_supply_chain.resources.lightsource_time import (
    parse_lightsource_timestamp,
)


@dataclass(frozen=True)
class CbomRowContext:
    """Shared identifiers for landing rows from one LightSource part."""

    part_id: str
    external_id: str
    extract_ts_utc: str
    run_id: str


@dataclass
class CbomRowBuffers:
    """Accumulated row collections for CBOM landing tables."""

    raw: list[dict[str, Any]] = field(default_factory=list)
    parts: list[dict[str, Any]] = field(default_factory=list)
    revisions: list[dict[str, Any]] = field(default_factory=list)
    revision_diffs: list[dict[str, Any]] = field(default_factory=list)
    properties: list[dict[str, Any]] = field(default_factory=list)
    edges: list[dict[str, Any]] = field(default_factory=list)
    hierarchies: list[dict[str, Any]] = field(default_factory=list)


def _serialize_value(value: Any) -> str | None:
    """Serialize scalar or nested values for Snowflake VARCHAR landing tables."""
    if value is None:
        return None
    if isinstance(value, (list, dict)):
        return json.dumps(value, sort_keys=True, default=str)
    return str(value)


def _revision_sort_key(revision: dict[str, Any]) -> tuple[int, str, str]:
    """Internal helper for stable revision ordering."""
    generation = revision.get("generation")
    try:
        generation_value = int(generation) if generation is not None else 0
    except (TypeError, ValueError):
        generation_value = 0
    created_value = str(revision.get("created") or "")
    revision_id = str(revision.get("id") or "")
    return generation_value, created_value, revision_id


def _collection_snapshot(entries: list[dict[str, Any]]) -> str:
    """Create a stable comparison value for revision child collections."""
    serialized_entries = [
        json.dumps(entry, sort_keys=True, default=str) for entry in entries
    ]
    return json.dumps(sorted(serialized_entries))


def _property_summary(revision: dict[str, Any]) -> str:
    """Summarize custom properties for revision comparison."""
    properties = []
    for edge in revision.get("customProperties", {}).get("edges", []):
        node = edge.get("node", {})
        metadata = node.get("metadata") or node.get("propertyMetadata") or {}
        user_value = node.get("userValue") or {}
        properties.append(
            {
                "name": metadata.get("name"),
                "value_type": metadata.get("valueType"),
                "visibility": node.get("visibility"),
                "string_value": node.get("stringValue"),
                "number_value": node.get("numberValue"),
                "user_id": user_value.get("id"),
                "user_email": user_value.get("emailAddress"),
            }
        )
    return _collection_snapshot(properties)


def _subcomponent_summary(revision: dict[str, Any]) -> str:
    """Summarize subcomponents for revision comparison."""
    subcomponents = []
    for edge in revision.get("activeSubcomponents", {}).get("edges", []):
        node = edge.get("node", {})
        child_revision = node.get("childPartRevision", {}) or {}
        child_part = child_revision.get("part", {}) or {}
        subcomponents.append(
            {
                "id": node.get("id"),
                "ord": node.get("ord"),
                "quantity": node.get("quantity"),
                "child_revision_id": child_revision.get("id"),
                "child_part_id": child_part.get("id"),
                "child_external_id": child_part.get("externalId"),
            }
        )
    return _collection_snapshot(subcomponents)


def _hierarchy_summary(revision: dict[str, Any]) -> str:
    """Summarize hierarchy entries for revision comparison."""
    hierarchy_entries = []
    for edge in revision.get("hierarchicalSubcomponentEntries", {}).get(
        "edges", []
    ):
        node = edge.get("node", {})
        subcomponent = node.get("subcomponent", {}) or {}
        child_revision = subcomponent.get("childPartRevision", {}) or {}
        child_part = child_revision.get("part", {}) or {}
        hierarchy_entries.append(
            {
                "index": node.get("hierarchyIndex"),
                "level": node.get("level"),
                "subcomponent_id": subcomponent.get("id"),
                "quantity": subcomponent.get("quantity"),
                "child_revision_id": child_revision.get("id"),
                "child_part_id": child_part.get("id"),
                "child_external_id": child_part.get("externalId"),
            }
        )
    return _collection_snapshot(hierarchy_entries)


def _revision_collection_summaries(revision: dict[str, Any]) -> dict[str, str]:
    """Summarize revision collections with comparison-relevant values."""
    return {
        "custom_properties": _property_summary(revision),
        "active_subcomponents": _subcomponent_summary(revision),
        "hierarchical_entries": _hierarchy_summary(revision),
    }


def _revision_summary(revision: dict[str, Any]) -> dict[str, str | None]:
    """Internal helper for summarize revision comparison fields."""
    summary: dict[str, str | None] = {
        "generation": _serialize_value(revision.get("generation")),
        "num": _serialize_value(revision.get("num")),
        "name": _serialize_value(revision.get("name")),
        "notes": _serialize_value(revision.get("notes")),
        "quantity_preferred_unit": _serialize_value(
            revision.get("quantityPreferredUnit")
        ),
        "quantity_type": _serialize_value(revision.get("quantityType")),
    }
    summary.update(_revision_collection_summaries(revision))
    return summary


def build_revision_diff_rows(
    part_graph: dict[str, Any],
    extract_ts_utc: str,
    run_id: str,
) -> list[dict[str, Any]]:
    """Internal helper for build flat revision diff rows."""
    part_id = str(part_graph.get("id") or "")
    external_id = str(part_graph.get("externalId") or "")
    ordered_revisions = sorted(
        [
            revision
            for revision in part_graph.get("revisions", [])
            if revision.get("id")
        ],
        key=_revision_sort_key,
    )
    diff_rows: list[dict[str, Any]] = []
    comparison_fields = (
        "name",
        "notes",
        "quantity_type",
        "quantity_preferred_unit",
        "custom_properties",
        "active_subcomponents",
        "hierarchical_entries",
    )

    for base_revision, compare_revision in zip(
        ordered_revisions,
        ordered_revisions[1:],
    ):
        base_summary = _revision_summary(base_revision)
        compare_summary = _revision_summary(compare_revision)
        for field_name in comparison_fields:
            if base_summary[field_name] == compare_summary[field_name]:
                continue
            diff_rows.append(
                {
                    "part_id": part_id,
                    "external_id": external_id,
                    "base_revision_id": _serialize_value(
                        base_revision.get("id")
                    ),
                    "base_revision_generation": base_summary["generation"],
                    "base_revision_num": base_summary["num"],
                    "base_revision_name": base_summary["name"],
                    "compare_revision_id": _serialize_value(
                        compare_revision.get("id")
                    ),
                    "compare_revision_generation": compare_summary[
                        "generation"
                    ],
                    "compare_revision_num": compare_summary["num"],
                    "compare_revision_name": compare_summary["name"],
                    "field_name": field_name,
                    "base_value": base_summary[field_name],
                    "compare_value": compare_summary[field_name],
                    "extract_ts_utc": extract_ts_utc,
                    "run_id": run_id,
                }
            )
    return diff_rows


def _rows_to_dataframe(
    rows: list[dict[str, Any]],
    columns: tuple[str, ...],
) -> pd.DataFrame:
    """Create a DataFrame with a fixed column ordering."""
    return pd.DataFrame(rows, columns=list(columns))


def _append_cbom_revision_rows(
    revision: dict[str, Any],
    row_context: CbomRowContext,
    rows: CbomRowBuffers,
) -> None:
    """Append all landing rows derived from one part revision."""
    revision_id = str(revision.get("id") or "")
    rows.revisions.append(
        {
            "part_revision_id": revision_id,
            "part_id": row_context.part_id,
            "external_id": row_context.external_id,
            "generation": _serialize_value(revision.get("generation")),
            "ord": _serialize_value(revision.get("ord")),
            "num": _serialize_value(revision.get("num")),
            "name": _serialize_value(revision.get("name")),
            "alias": _serialize_value(revision.get("alias")),
            "notes": _serialize_value(revision.get("notes")),
            "quantity_preferred_unit": _serialize_value(
                revision.get("quantityPreferredUnit")
            ),
            "quantity_type": _serialize_value(revision.get("quantityType")),
            "created_ts": _serialize_value(revision.get("created")),
            "last_updated_ts": _serialize_value(revision.get("lastUpdated")),
            "extract_ts_utc": row_context.extract_ts_utc,
            "run_id": row_context.run_id,
        }
    )
    _append_property_rows(revision, row_context, rows, revision_id)
    _append_edge_rows(revision, row_context, rows)
    _append_hierarchy_rows(revision, row_context, rows, revision_id)


def _append_property_rows(
    revision: dict[str, Any],
    row_context: CbomRowContext,
    rows: CbomRowBuffers,
    revision_id: str,
) -> None:
    """Append custom property landing rows for one revision."""
    for edge in revision.get("customProperties", {}).get("edges", []):
        node = edge.get("node", {})
        metadata = node.get("metadata") or node.get("propertyMetadata")
        user_value = node.get("userValue", {}) or {}
        rows.properties.append(
            {
                "part_revision_id": revision_id,
                "part_id": row_context.part_id,
                "external_id": row_context.external_id,
                "property_id": _serialize_value(node.get("id")),
                "property_metadata_id": _serialize_value(
                    metadata.get("id") if isinstance(metadata, dict) else None
                ),
                "property_name": _serialize_value(
                    metadata.get("name")
                    if isinstance(metadata, dict)
                    else None
                ),
                "value_type": _serialize_value(
                    metadata.get("valueType")
                    if isinstance(metadata, dict)
                    else None
                ),
                "visibility": _serialize_value(node.get("visibility")),
                "string_value": _serialize_value(node.get("stringValue")),
                "number_value": _serialize_value(node.get("numberValue")),
                "user_id_value": _serialize_value(user_value.get("id")),
                "user_email_value": _serialize_value(
                    user_value.get("emailAddress")
                ),
                "extract_ts_utc": row_context.extract_ts_utc,
                "run_id": row_context.run_id,
            }
        )


def _append_edge_rows(
    revision: dict[str, Any],
    row_context: CbomRowContext,
    rows: CbomRowBuffers,
) -> None:
    """Append active subcomponent landing rows for one revision."""
    for edge in revision.get("activeSubcomponents", {}).get("edges", []):
        node = edge.get("node", {})
        parent_part = node.get("parentPartRevision", {}).get("part", {}) or {}
        child_revision = node.get("childPartRevision", {}) or {}
        child_part = child_revision.get("part", {}) or {}
        rows.edges.append(
            {
                "parent_part_revision_id": _serialize_value(
                    node.get("parentPartRevision", {}).get("id")
                ),
                "parent_part_id": _serialize_value(parent_part.get("id")),
                "parent_external_id": _serialize_value(
                    parent_part.get("externalId")
                ),
                "subcomponent_id": _serialize_value(node.get("id")),
                "child_part_revision_id": _serialize_value(
                    child_revision.get("id")
                ),
                "child_part_id": _serialize_value(child_part.get("id")),
                "child_external_id": _serialize_value(
                    child_part.get("externalId")
                ),
                "line_ord": _serialize_value(node.get("ord")),
                "quantity": _serialize_value(node.get("quantity")),
                "extract_ts_utc": row_context.extract_ts_utc,
                "run_id": row_context.run_id,
            }
        )


def _append_hierarchy_rows(
    revision: dict[str, Any],
    row_context: CbomRowContext,
    rows: CbomRowBuffers,
    revision_id: str,
) -> None:
    """Append hierarchy landing rows for one revision."""
    for edge in revision.get("hierarchicalSubcomponentEntries", {}).get(
        "edges", []
    ):
        node = edge.get("node", {})
        subcomponent = node.get("subcomponent", {}) or {}
        parent_revision = subcomponent.get("parentPartRevision", {}) or {}
        parent_part = parent_revision.get("part", {}) or {}
        child_revision = subcomponent.get("childPartRevision", {}) or {}
        child_part = child_revision.get("part", {}) or {}
        rows.hierarchies.append(
            {
                "root_part_revision_id": revision_id,
                "root_part_id": row_context.part_id,
                "root_external_id": row_context.external_id,
                "hierarchy_index": _serialize_value(
                    node.get("hierarchyIndex")
                ),
                "hierarchy_level": _serialize_value(node.get("level")),
                "subcomponent_id": _serialize_value(subcomponent.get("id")),
                "parent_part_revision_id": _serialize_value(
                    parent_revision.get("id")
                ),
                "parent_part_id": _serialize_value(parent_part.get("id")),
                "parent_external_id": _serialize_value(
                    parent_part.get("externalId")
                ),
                "child_part_revision_id": _serialize_value(
                    child_revision.get("id")
                ),
                "child_part_id": _serialize_value(child_part.get("id")),
                "child_external_id": _serialize_value(
                    child_part.get("externalId")
                ),
                "quantity": _serialize_value(subcomponent.get("quantity")),
                "extract_ts_utc": row_context.extract_ts_utc,
                "run_id": row_context.run_id,
            }
        )


def _append_part_rows(
    rows: CbomRowBuffers,
    part_graph: dict[str, Any],
    extract_ts_utc: str,
    run_id: str,
    snowflake_item_lookup: dict[str, dict[str, str | None]],
) -> CbomRowContext:
    """Append raw and part landing rows for one LightSource part."""
    part_id = str(part_graph.get("id") or "")
    external_id = str(part_graph.get("externalId") or "")
    latest_revision = part_graph.get("latestRevision", {}) or {}
    rows.raw.append(
        {
            "part_id": part_id,
            "external_id": external_id,
            "archived_flag": _serialize_value(part_graph.get("archived")),
            "extract_ts_utc": extract_ts_utc,
            "run_id": run_id,
            "payload_json": json.dumps(
                part_graph,
                sort_keys=True,
                default=str,
            ),
        }
    )
    snowflake_item = snowflake_item_lookup.get(external_id.strip().lower(), {})
    rows.parts.append(
        {
            "part_id": part_id,
            "external_id": external_id,
            "sku": snowflake_item.get("sku"),
            "master_item": snowflake_item.get("master_item"),
            "item_description": snowflake_item.get("item_description"),
            "archived_flag": _serialize_value(part_graph.get("archived")),
            "latest_revision_id": _serialize_value(latest_revision.get("id")),
            "latest_revision_num": _serialize_value(
                latest_revision.get("num")
            ),
            "latest_revision_name": _serialize_value(
                latest_revision.get("name")
            ),
            "latest_revision_last_updated_ts": _serialize_value(
                latest_revision.get("lastUpdated")
            ),
            "extract_ts_utc": extract_ts_utc,
            "run_id": run_id,
        }
    )
    return CbomRowContext(part_id, external_id, extract_ts_utc, run_id)


def flatten_cbom_payloads(
    part_graphs: list[dict[str, Any]],
    extract_ts_utc: str,
    run_id: str,
    snowflake_item_lookup: dict[str, dict[str, str | None]],
) -> dict[str, pd.DataFrame]:
    """Flatten extracted CBOM graphs into Snowflake landing tables."""
    rows = CbomRowBuffers()
    for part_graph in part_graphs:
        row_context = _append_part_rows(
            rows,
            part_graph,
            extract_ts_utc,
            run_id,
            snowflake_item_lookup,
        )
        for revision in part_graph.get("revisions", []):
            _append_cbom_revision_rows(revision, row_context, rows)
        rows.revision_diffs.extend(
            build_revision_diff_rows(part_graph, extract_ts_utc, run_id)
        )
    return {
        CBOM_RAW_TABLE: _rows_to_dataframe(rows.raw, CBOM_RAW_COLUMNS),
        CBOM_PART_TABLE: _rows_to_dataframe(rows.parts, CBOM_PART_COLUMNS),
        CBOM_REVISION_TABLE: _rows_to_dataframe(
            rows.revisions, CBOM_REVISION_COLUMNS
        ),
        CBOM_REVISION_DIFF_TABLE: _rows_to_dataframe(
            rows.revision_diffs, CBOM_REVISION_DIFF_COLUMNS
        ),
        CBOM_PROPERTY_TABLE: _rows_to_dataframe(
            rows.properties, CBOM_PROPERTY_COLUMNS
        ),
        CBOM_EDGE_TABLE: _rows_to_dataframe(rows.edges, CBOM_EDGE_COLUMNS),
        CBOM_HIERARCHY_TABLE: _rows_to_dataframe(
            rows.hierarchies, CBOM_HIERARCHY_COLUMNS
        ),
    }


def latest_cbom_timestamp(
    part_graphs: list[dict[str, Any]],
) -> datetime | None:
    """Return the newest revision timestamp seen in extracted CBOM payloads."""
    newest: datetime | None = None
    for part_graph in part_graphs:
        for revision in part_graph.get("revisions", []):
            revision_ts = revision.get("lastUpdated") or revision.get(
                "created"
            )
            parsed_ts = parse_lightsource_timestamp(revision_ts)
            if parsed_ts is None:
                continue
            if newest is None or parsed_ts > newest:
                newest = parsed_ts
    return newest
