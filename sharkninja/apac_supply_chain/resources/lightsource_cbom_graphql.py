"""Reusable LightSource GraphQL operations for CBOM extraction."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

from sharkninja.apac_supply_chain.light_source_constant import (
    CBOM_ACTIVE_MATERIALS_QUERY,
    CBOM_PARENT_COUNT_QUERY,
    CBOM_PART_REVISIONS_QUERY,
    CBOM_PART_SEARCH_ORDER_BY,
    CBOM_PART_SEARCH_QUERY,
    CBOM_REVISION_BASE_QUERY,
    CBOM_REVISION_CUSTOM_PROPERTIES_QUERY,
    CBOM_REVISION_HIERARCHY_QUERY,
    CBOM_REVISION_SUBCOMPONENTS_QUERY,
    CBOM_WEIGHTED_TREE_QUERY,
    COMMON_LIGHTSOURCE_API_KEY_ENV,
)
from sharkninja.apac_supply_chain.resources.lightsource_item_graphql import (
    _graphql_client_options,
)
from sharkninja.apac_supply_chain.resources.lightsource_time import (
    parse_lightsource_timestamp,
)
from sharkninja.apac_supply_chain.resources.lightsource_util import (
    LightSourceGraphQLClient,
)


@dataclass(frozen=True)
class LightSourceCbomPageSizes:
    """Connection page-size settings for CBOM extraction."""

    revision_page_size: int
    custom_property_page_size: int
    subcomponent_page_size: int
    hierarchy_page_size: int


@dataclass(frozen=True)
class CbomParentSearchParams:
    """Parameters for LightSource CBOM parent search."""

    query: str
    page_size: int
    show_archived: bool
    with_subcomponents_only: bool
    since_ts: datetime | str | None = None
    max_results: int | None = None
    completed_parent_states: dict[str, datetime | None] | None = None


class LightSourceCbomGraphQL:
    """GraphQL client wrapper for LightSource CBOM extraction."""

    def __init__(
        self,
        api_url: Optional[str] = None,
        headers: Optional[dict[str, str]] = None,
        **client_options: Any,
    ) -> None:
        """Initialize the instance with required dependencies."""
        endpoint = api_url or os.getenv("LS_GRAPHQL_DOMAIN") or ""
        self.client = LightSourceGraphQLClient(
            endpoint=endpoint,
            api_key=os.getenv(COMMON_LIGHTSOURCE_API_KEY_ENV),
            **_graphql_client_options(headers, dict(client_options)),
        )

    def execute_query(
        self,
        query: str,
        variables: Optional[dict[str, Any]] = None,
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Executes a GraphQL request and returns response data and request ID."""
        return self.client.execute(query, variables)

    @staticmethod
    def _parse_last_updated(value: Any) -> datetime | None:
        """Parse LightSource lastUpdated values into UTC-aware datetimes."""
        return parse_lightsource_timestamp(value)

    @staticmethod
    def _parse_since_ts(value: datetime | str | None) -> datetime | None:
        """Parse an optional search lower-bound timestamp."""
        if isinstance(value, str) and not value.strip():
            return None
        return parse_lightsource_timestamp(value)

    @staticmethod
    def _is_completed_unchanged_parent(
        part_id: str,
        node_last_updated: datetime | None,
        completed_parent_states: dict[str, datetime | None],
    ) -> bool:
        """Return True when a parent was already completed at this version."""
        if part_id not in completed_parent_states:
            return False
        completed_last_updated = completed_parent_states[part_id]
        # Both sides unknown means LightSource exposes no version to compare.
        if completed_last_updated is None and node_last_updated is None:
            return True
        if completed_last_updated is None or node_last_updated is None:
            return False
        return completed_last_updated >= node_last_updated

    @staticmethod
    def _search_variables(
        params: CbomParentSearchParams,
        after: str | None,
    ) -> dict[str, Any]:
        """Build variables for the parent search query."""
        return {
            "query": params.query,
            "first": params.page_size,
            "after": after,
            "orderBy": CBOM_PART_SEARCH_ORDER_BY,
            "exactMatch": bool(params.query.strip()),
            "showArchived": params.show_archived,
            "withSubcomponentsOnly": params.with_subcomponents_only,
        }

    def _should_stop_at_watermark(
        self,
        node_last_updated: datetime | None,
        parsed_since_ts: datetime | None,
    ) -> bool:
        """Return True when updated-date pagination reached older records."""
        return (
            parsed_since_ts is not None
            and node_last_updated is not None
            and node_last_updated < parsed_since_ts
        )

    def _append_parent_search_node(
        self,
        node: dict[str, Any],
        params: CbomParentSearchParams,
        parsed_since_ts: datetime | None,
        parts: list[dict[str, Any]],
    ) -> bool:
        """Append one search node when it is eligible; return False to stop."""
        part_id = str(node.get("id") or "").strip()
        latest_revision = node.get("latestRevision") or {}
        node_last_updated = self._parse_last_updated(
            latest_revision.get("lastUpdated")
        )
        if self._is_completed_unchanged_parent(
            part_id,
            node_last_updated,
            params.completed_parent_states or {},
        ):
            return True
        if self._should_stop_at_watermark(node_last_updated, parsed_since_ts):
            return False
        parts.append(node)
        return not (
            params.max_results is not None
            and params.max_results > 0
            and len(parts) >= params.max_results
        )

    def search_bom_parent_parts(
        self,
        params: CbomParentSearchParams,
    ) -> list[dict[str, Any]]:
        """Search for LightSource parts using the recommended updated-date window."""
        parts: list[dict[str, Any]] = []
        after: str | None = None
        parsed_since_ts = self._parse_since_ts(params.since_ts)

        while True:
            if params.max_results is not None and params.max_results > 0:
                if len(parts) >= params.max_results:
                    return parts
            response, _ = self.execute_query(
                CBOM_PART_SEARCH_QUERY,
                self._search_variables(params, after),
            )
            payload = response.get("partSearch", {})
            edges = payload.get("edges", [])
            if not edges:
                return parts

            for edge in edges:
                node = edge.get("node")
                if node is None:
                    continue
                if not self._append_parent_search_node(
                    node,
                    params,
                    parsed_since_ts,
                    parts,
                ):
                    return parts

            page_info = payload.get("pageInfo", {})
            if not page_info.get("hasNextPage"):
                return parts
            after = page_info.get("endCursor")

    def count_bom_parent_parts(
        self,
        *,
        query: str,
        show_archived: bool,
        with_subcomponents_only: bool,
    ) -> int:
        """Return LightSource's total parent item count for a search."""
        response, _ = self.execute_query(
            CBOM_PARENT_COUNT_QUERY,
            {
                "query": query,
                "exactMatch": bool(query.strip()),
                "showArchived": show_archived,
                "withSubcomponentsOnly": with_subcomponents_only,
            },
        )
        return int(response.get("partSearch", {}).get("totalCount") or 0)

    def fetch_part_graph(
        self,
        part_id: str,
        page_sizes: LightSourceCbomPageSizes,
    ) -> dict[str, Any]:
        """Fetch a part plus all revision, property, and BOM hierarchy data."""
        part = self._fetch_part_with_revision_stubs(
            part_id,
            page_sizes.revision_page_size,
        )
        detailed_revisions = []
        for revision in part.get("revisions", []):
            revision_id = revision.get("id")
            if not revision_id:
                continue
            detailed_revision: dict[str, Any] = dict(
                self.fetch_revision_detail(revision_id, page_sizes)
            )
            # Some environments can return nulls for scalar fields in the
            # detail query even when the revision-list query has values.
            # Backfill from the stub revision to preserve created/updated timestamps.
            for field_name in (
                "generation",
                "ord",
                "created",
                "lastUpdated",
                "num",
                "name",
                "alias",
                "notes",
                "quantityPreferredUnit",
                "quantityType",
            ):
                if (
                    field_name not in detailed_revision
                    or detailed_revision.get(field_name) in (None, "")
                ):
                    detailed_revision[field_name] = revision.get(field_name)
            detailed_revision.setdefault("id", revision_id)
            detailed_revision.setdefault("part", revision.get("part", {}))
            detailed_revisions.append(detailed_revision)
        latest_revision_id = str(
            (part.get("latestRevision", {}) or {}).get("id") or ""
        ).strip()
        active_materials = self.fetch_active_materials(
            revision_id=latest_revision_id,
            page_size=page_sizes.hierarchy_page_size,
        )
        weighted_tree_nodes = self.fetch_weighted_tree_nodes(
            revision_id=latest_revision_id,
            page_size=page_sizes.hierarchy_page_size,
        )
        return {
            "id": part.get("id"),
            "externalId": part.get("externalId"),
            "archived": part.get("archived"),
            "latestRevision": part.get("latestRevision"),
            "revisions": detailed_revisions,
            "activeMaterials": active_materials,
            "weightedTreeNodes": weighted_tree_nodes,
        }

    def fetch_active_materials(
        self,
        revision_id: str,
        page_size: int,
    ) -> list[dict[str, Any]]:
        """Fetch all active material rollups for a part revision tree."""
        if not revision_id:
            return []
        after: str | None = None
        edges: list[dict[str, Any]] = []

        while True:
            response, _ = self.execute_query(
                CBOM_ACTIVE_MATERIALS_QUERY,
                {
                    "id": revision_id,
                    "after": after,
                    "first": page_size,
                    "targetCurrency": None,
                },
            )
            connection = response.get("partRevision", {}).get(
                "activeMaterials", {}
            )
            edges.extend(connection.get("edges", []))
            page_info = connection.get("pageInfo", {})
            if not page_info.get("hasNextPage"):
                return edges
            after = page_info.get("endCursor")

    def fetch_weighted_tree_nodes(
        self,
        revision_id: str,
        page_size: int,
    ) -> list[dict[str, Any]]:
        """Fetch the weighted tree node view for a part revision tree."""
        if not revision_id:
            return []
        after: str | None = None
        edges: list[dict[str, Any]] = []

        while True:
            response, _ = self.execute_query(
                CBOM_WEIGHTED_TREE_QUERY,
                {
                    "id": revision_id,
                    "after": after,
                    "first": page_size,
                    "nodeType": None,
                },
            )
            connection = response.get("partRevision", {}).get(
                "activeSubcomponentsWeightedTreeNodes", {}
            )
            edges.extend(connection.get("edges", []))
            page_info = connection.get("pageInfo", {})
            if not page_info.get("hasNextPage"):
                return edges
            after = page_info.get("endCursor")

    def fetch_revision_detail(
        self,
        revision_id: str,
        page_sizes: LightSourceCbomPageSizes,
    ) -> dict[str, Any]:
        """Fetch a revision and fully paginate its child connections."""
        response, _ = self.execute_query(
            CBOM_REVISION_BASE_QUERY,
            {"id": revision_id},
        )
        revision = dict(response.get("partRevision", {}))
        revision["customProperties"] = {
            "edges": self._fetch_revision_connection_edges(
                query=CBOM_REVISION_CUSTOM_PROPERTIES_QUERY,
                revision_id=revision_id,
                page_size=page_sizes.custom_property_page_size,
                connection_name="customProperties",
            )
        }
        revision["activeSubcomponents"] = {
            "edges": self._fetch_revision_connection_edges(
                query=CBOM_REVISION_SUBCOMPONENTS_QUERY,
                revision_id=revision_id,
                page_size=page_sizes.subcomponent_page_size,
                connection_name="activeSubcomponents",
            )
        }
        revision["hierarchicalSubcomponentEntries"] = {
            "edges": self._fetch_revision_connection_edges(
                query=CBOM_REVISION_HIERARCHY_QUERY,
                revision_id=revision_id,
                page_size=page_sizes.hierarchy_page_size,
                connection_name="hierarchicalSubcomponentEntries",
            )
        }
        return revision

    def _fetch_part_with_revision_stubs(
        self,
        part_id: str,
        revision_page_size: int,
    ) -> dict[str, Any]:
        """Fetch the full revision list for a part."""
        before: str | None = None
        revisions: list[dict[str, Any]] = []
        part_summary: dict[str, Any] | None = None

        while True:
            response, _ = self.execute_query(
                CBOM_PART_REVISIONS_QUERY,
                {
                    "id": part_id,
                    "before": before,
                    "last": revision_page_size,
                },
            )
            part = response.get("part", {})
            if part_summary is None:
                part_summary = {
                    "id": part.get("id"),
                    "externalId": part.get("externalId"),
                    "archived": part.get("archived"),
                    "latestRevision": part.get("latestRevision"),
                }

            revision_connection = part.get("revisions", {})
            page_nodes = [
                edge.get("node", {})
                for edge in revision_connection.get("edges", [])
                if edge.get("node") is not None
            ]
            revisions = page_nodes + revisions

            page_info = revision_connection.get("pageInfo", {})
            if not page_info.get("hasPreviousPage"):
                break
            before = page_info.get("startCursor")

        return {
            **(part_summary or {}),
            "revisions": revisions,
        }

    def _fetch_revision_connection_edges(
        self,
        *,
        query: str,
        revision_id: str,
        page_size: int,
        connection_name: str,
    ) -> list[dict[str, Any]]:
        """Fetch every page for a single revision connection."""
        edges: list[dict[str, Any]] = []
        after: str | None = None

        while True:
            response, _ = self.execute_query(
                query,
                {
                    "id": revision_id,
                    "after": after,
                    "first": page_size,
                },
            )
            part_revision = response.get("partRevision", {})
            connection = part_revision.get(connection_name, {})
            edges.extend(connection.get("edges", []))
            page_info = connection.get("pageInfo", {})
            if not page_info.get("hasNextPage"):
                return edges
            after = page_info.get("endCursor")
