"""Dagster asset for LightSource-to-Snowflake CBOM extraction."""

import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd
from dagster_snowflake import SnowflakeResource

from dagster import AssetExecutionContext, MaterializeResult, asset
from sharkninja.apac_supply_chain.constants import GROUP_NAME
from sharkninja.apac_supply_chain.light_source_constant import (
    CBOM_BATCH_SIZE,
    CBOM_CUSTOM_PROPERTY_PAGE_SIZE,
    CBOM_EDGE_TABLE,
    CBOM_FETCH_WORKERS,
    CBOM_HIERARCHY_PAGE_SIZE,
    CBOM_HIERARCHY_TABLE,
    CBOM_ITEM_SQL_PATH,
    CBOM_MAX_PARENT_PARTS_PER_RUN,
    CBOM_PART_SEARCH_PAGE_SIZE,
    CBOM_PART_TABLE,
    CBOM_PIPELINE_CONFIG,
    CBOM_PROPERTY_TABLE,
    CBOM_RAW_TABLE,
    CBOM_REVISION_DIFF_TABLE,
    CBOM_REVISION_PAGE_SIZE,
    CBOM_REVISION_TABLE,
    CBOM_SEARCH_QUERIES,
    CBOM_SHOW_ARCHIVED,
    CBOM_SUBCOMPONENT_PAGE_SIZE,
    CBOM_TABLE_PREFIX,
    CBOM_WITH_SUBCOMPONENTS_ONLY,
    COMMON_BACKOFF_SECONDS,
    COMMON_MAX_RETRIES,
)
from sharkninja.apac_supply_chain.resources.lightsource_cbom_graphql import (
    CbomParentSearchParams,
    LightSourceCbomGraphQL,
    LightSourceCbomPageSizes,
)
from sharkninja.apac_supply_chain.resources.lightsource_cbom_transform import (
    build_revision_diff_rows,
    flatten_cbom_payloads,
    latest_cbom_timestamp,
)
from sharkninja.apac_supply_chain.resources.lightsource_snowflake import (
    LightSourceSnowflake,
    ReplaceRowsScope,
)
from sharkninja.apac_supply_chain.resources.lightsource_time import (
    parse_lightsource_timestamp,
)
from sharkninja.apac_supply_chain.resources.lightsource_util import (
    _get_effective_since_ts,
    safe_api_call,
)


@dataclass(frozen=True)
class _CbomExecutionOptions:
    """Execution tuning options for CBOM extraction."""

    batch_size: int
    fetch_workers: int
    dry_run: bool


@dataclass(frozen=True)
class _CbomIncrementalOptions:
    """Incremental-window options for CBOM extraction."""

    full_refresh: bool
    incremental_lookback_minutes: int
    configured_since_ts: str | None


@dataclass(frozen=True)
class _CbomSearchOptions:
    """LightSource parent-search options for CBOM extraction."""

    search_queries: tuple[str, ...]
    part_search_page_size: int
    max_parent_parts_per_run: int
    show_archived: bool
    with_subcomponents_only: bool


@dataclass(frozen=True)
class _CbomPipelineOptions:
    """Internal container for CBOM pipeline settings."""

    execution: _CbomExecutionOptions
    incremental: _CbomIncrementalOptions
    search: _CbomSearchOptions
    page_sizes: LightSourceCbomPageSizes

    @property
    def batch_size(self) -> int:
        """Return configured traversal batch size."""
        return self.execution.batch_size

    @property
    def fetch_workers(self) -> int:
        """Return configured parallel fetch workers."""
        return self.execution.fetch_workers

    @property
    def dry_run(self) -> bool:
        """Return whether the pipeline should skip writes."""
        return self.execution.dry_run

    @property
    def full_refresh(self) -> bool:
        """Return whether the pipeline should ignore saved watermarks."""
        return self.incremental.full_refresh

    @property
    def incremental_lookback_minutes(self) -> int:
        """Return configured overlap in minutes for incremental reads."""
        return self.incremental.incremental_lookback_minutes

    @property
    def configured_since_ts(self) -> str | None:
        """Return manually configured lower-bound timestamp."""
        return self.incremental.configured_since_ts

    @property
    def search_queries(self) -> tuple[str, ...]:
        """Return configured parent search queries."""
        return self.search.search_queries

    @property
    def part_search_page_size(self) -> int:
        """Return parent search page size."""
        return self.search.part_search_page_size

    @property
    def max_parent_parts_per_run(self) -> int:
        """Return max selected parent roots per run."""
        return self.search.max_parent_parts_per_run

    @property
    def show_archived(self) -> bool:
        """Return whether archived LightSource parts are included."""
        return self.search.show_archived

    @property
    def with_subcomponents_only(self) -> bool:
        """Return whether parent search is restricted to BOM parents."""
        return self.search.with_subcomponents_only


@dataclass(frozen=True)
class _CbomExtractionResult:
    """Result bundle from CBOM extraction before flattening."""

    part_graphs: list[dict[str, Any]]
    parent_count: int
    parent_limit_reached: bool
    parent_state_rows: list[dict[str, Any]]


@dataclass(frozen=True)
class _CbomDiscoveryState:
    """State needed during CBOM parent discovery."""

    effective_since_ts: datetime | None
    completed_parent_states: dict[str, datetime | None]


def _parse_cbom_pipeline_options(
    options: dict[str, Any],
) -> _CbomPipelineOptions:
    """Internal helper for parse CBOM pipeline options."""
    search_queries = tuple(
        query.strip()
        for query in options.get("search_queries", CBOM_SEARCH_QUERIES)
        if str(query).strip()
    )
    configured_since_ts: str | None = str(
        options.get("since_ts", "") or ""
    ).strip()
    if not configured_since_ts:
        configured_since_ts = None
    return _CbomPipelineOptions(
        execution=_CbomExecutionOptions(
            batch_size=max(1, int(options.get("batch_size", CBOM_BATCH_SIZE))),
            fetch_workers=max(
                1,
                int(options.get("fetch_workers", CBOM_FETCH_WORKERS)),
            ),
            dry_run=bool(options.get("dry_run", False)),
        ),
        incremental=_CbomIncrementalOptions(
            full_refresh=bool(options.get("full_refresh", False)),
            incremental_lookback_minutes=max(
                0,
                int(options.get("incremental_lookback_minutes", 0)),
            ),
            configured_since_ts=configured_since_ts,
        ),
        search=_CbomSearchOptions(
            search_queries=search_queries,
            part_search_page_size=max(
                1,
                int(
                    options.get(
                        "part_search_page_size",
                        CBOM_PART_SEARCH_PAGE_SIZE,
                    )
                ),
            ),
            max_parent_parts_per_run=max(
                0,
                int(
                    options.get(
                        "max_parent_parts_per_run",
                        CBOM_MAX_PARENT_PARTS_PER_RUN,
                    )
                ),
            ),
            show_archived=bool(
                options.get("show_archived", CBOM_SHOW_ARCHIVED)
            ),
            with_subcomponents_only=bool(
                options.get(
                    "with_subcomponents_only",
                    CBOM_WITH_SUBCOMPONENTS_ONLY,
                )
            ),
        ),
        page_sizes=LightSourceCbomPageSizes(
            revision_page_size=max(
                1,
                int(
                    options.get(
                        "revision_page_size",
                        CBOM_REVISION_PAGE_SIZE,
                    )
                ),
            ),
            custom_property_page_size=max(
                1,
                int(
                    options.get(
                        "custom_property_page_size",
                        CBOM_CUSTOM_PROPERTY_PAGE_SIZE,
                    )
                ),
            ),
            subcomponent_page_size=max(
                1,
                int(
                    options.get(
                        "subcomponent_page_size",
                        CBOM_SUBCOMPONENT_PAGE_SIZE,
                    )
                ),
            ),
            hierarchy_page_size=max(
                1,
                int(
                    options.get(
                        "hierarchy_page_size",
                        CBOM_HIERARCHY_PAGE_SIZE,
                    )
                ),
            ),
        ),
    )


def _has_snowflake_source(part_graph: dict[str, Any]) -> bool:
    """Return True when a revision custom property is source=snowflake."""
    for revision in part_graph.get("revisions", []):
        for edge in revision.get("customProperties", {}).get("edges", []):
            node = edge.get("node", {})
            metadata = (
                node.get("metadata") or node.get("propertyMetadata") or {}
            )
            prop_name = str(metadata.get("name") or "").strip().casefold()
            property_value = str(node.get("stringValue") or "").strip()
            if (
                prop_name == "source"
                and property_value.casefold() == "snowflake"
            ):
                return True
    return False


def _fetch_snowflake_item_lookup(
    snowflake_conn: Any,
) -> dict[str, dict[str, str | None]]:
    """Query PROD.DIM.ITEM and return a lowercase-SKU-keyed lookup dict."""
    snowflake_client = LightSourceSnowflake(snowflake_conn)
    dataframe = snowflake_client.fetch_data(CBOM_ITEM_SQL_PATH)
    records = snowflake_client.convert_to_dict(dataframe)
    lookup: dict[str, dict[str, str | None]] = {}
    for record in records:
        sku = str(record.get("sku") or "").strip().lower()
        if not sku:
            continue
        lookup[sku] = {
            "sku": str(record.get("sku") or "").strip() or None,
            "master_item": str(record.get("master_item") or "").strip()
            or None,
            "item_description": str(
                record.get("item_description") or ""
            ).strip()
            or None,
        }
    return lookup


def _parse_cbom_timestamp(value: Any) -> datetime | None:
    """Parse LightSource timestamps to UTC-aware datetimes."""
    return parse_lightsource_timestamp(value)


def _build_revision_diff_rows(
    part_graph: dict[str, Any],
    extract_ts_utc: str,
    run_id: str,
) -> list[dict[str, Any]]:
    """Compatibility wrapper for targeted tests."""
    return build_revision_diff_rows(part_graph, extract_ts_utc, run_id)


def _filter_cbom_parent_parts(
    parent_parts: list[dict[str, Any]],
    since_ts: datetime | None,
) -> list[dict[str, Any]]:
    """Keep only CBOM root parts changed since the configured watermark."""
    if since_ts is None:
        return parent_parts

    filtered_parts: list[dict[str, Any]] = []
    for part in parent_parts:
        latest_revision = part.get("latestRevision") or {}
        part_updated = latest_revision.get("lastUpdated")
        parsed_ts = _parse_cbom_timestamp(part_updated)
        if parsed_ts is None:
            filtered_parts.append(part)
            continue
        if parsed_ts >= since_ts:
            filtered_parts.append(part)
    return filtered_parts


def _build_cbom_parent_state_rows(
    parent_parts: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Build parent-level completion state rows from selected root parts."""
    parent_states: list[dict[str, Any]] = []
    for part in parent_parts:
        parent_part_id = str(part.get("id") or "").strip()
        if not parent_part_id:
            continue
        latest_revision = part.get("latestRevision") or {}
        parent_states.append(
            {
                "parent_part_id": parent_part_id,
                "parent_external_id": str(part.get("externalId") or "").strip()
                or None,
                "latest_revision_last_updated_ts": _parse_cbom_timestamp(
                    latest_revision.get("lastUpdated")
                ),
            }
        )
    return parent_states


def _cbom_discovery_state(
    settings: _CbomPipelineOptions,
    snowflake_conn: Any | None,
) -> _CbomDiscoveryState:
    """Load watermark and completed-parent state for discovery."""
    if settings.dry_run or settings.full_refresh or snowflake_conn is None:
        return _CbomDiscoveryState(None, {})

    state_client = LightSourceSnowflake(snowflake_conn)
    state_client.ensure_state_table()
    state_client.ensure_cbom_parent_process_state_table()
    effective_since_ts = _get_effective_since_ts(
        settings.configured_since_ts,
        state_client.get_state_timestamp("cbom"),
    )
    if effective_since_ts and settings.incremental_lookback_minutes > 0:
        effective_since_ts -= timedelta(
            minutes=settings.incremental_lookback_minutes
        )
    return _CbomDiscoveryState(
        effective_since_ts,
        state_client.get_completed_cbom_parent_states(),
    )


def _log_cbom_parent_count(
    context: AssetExecutionContext,
    graphql_client: LightSourceCbomGraphQL,
    settings: _CbomPipelineOptions,
    search_query: str,
) -> None:
    """Log LightSource parent count for one search query."""

    def _count() -> int:
        return graphql_client.count_bom_parent_parts(
            query=search_query,
            show_archived=settings.show_archived,
            with_subcomponents_only=settings.with_subcomponents_only,
        )

    parent_total_count = safe_api_call(
        _count,
        COMMON_MAX_RETRIES,
        backoff_seconds=COMMON_BACKOFF_SECONDS,
    )
    context.log.info(
        "CBOM parent search count | query=%s total_count=%s "
        "max_parent_parts_per_run=%s",
        search_query or "<all>",
        parent_total_count,
        settings.max_parent_parts_per_run,
    )


def _search_cbom_parent_query(
    graphql_client: LightSourceCbomGraphQL,
    settings: _CbomPipelineOptions,
    discovery_state: _CbomDiscoveryState,
    search_query: str,
    selected_count: int,
) -> list[dict[str, Any]]:
    """Search one parent query while respecting the per-run parent cap."""
    max_results = None
    if settings.max_parent_parts_per_run > 0:
        remaining = settings.max_parent_parts_per_run - selected_count
        if remaining <= 0:
            return []
        max_results = remaining

    def _search() -> list[dict[str, Any]]:
        return graphql_client.search_bom_parent_parts(
            CbomParentSearchParams(
                query=search_query,
                page_size=settings.part_search_page_size,
                show_archived=settings.show_archived,
                with_subcomponents_only=settings.with_subcomponents_only,
                since_ts=discovery_state.effective_since_ts,
                max_results=max_results,
                completed_parent_states=discovery_state.completed_parent_states,
            )
        )

    return safe_api_call(
        _search,
        COMMON_MAX_RETRIES,
        backoff_seconds=COMMON_BACKOFF_SECONDS,
    )


def _discover_cbom_parent_parts(
    context: AssetExecutionContext,
    graphql_client: LightSourceCbomGraphQL,
    settings: _CbomPipelineOptions,
    snowflake_conn: Any | None = None,
) -> tuple[list[dict[str, Any]], bool]:
    """Discover distinct BOM parent parts across configured search queries."""
    parent_parts_by_id: dict[str, dict[str, Any]] = {}
    search_queries = settings.search_queries or ("",)
    discovery_state = _cbom_discovery_state(settings, snowflake_conn)
    parent_limit_reached = False

    context.log.info(
        "CBOM incremental state loaded | since_ts=%s completed_parents=%s "
        "full_refresh=%s",
        discovery_state.effective_since_ts,
        len(discovery_state.completed_parent_states),
        settings.full_refresh,
    )

    for search_query in search_queries:
        _log_cbom_parent_count(context, graphql_client, settings, search_query)
        query_parent_parts = _search_cbom_parent_query(
            graphql_client,
            settings,
            discovery_state,
            search_query,
            len(parent_parts_by_id),
        )
        for part in query_parent_parts:
            part_id = str(part.get("id") or "").strip()
            if part_id and part_id not in parent_parts_by_id:
                parent_parts_by_id[part_id] = part
                if (
                    settings.max_parent_parts_per_run > 0
                    and len(parent_parts_by_id)
                    >= settings.max_parent_parts_per_run
                ):
                    parent_limit_reached = True
                    break
        if parent_limit_reached:
            break
    parent_parts = list(parent_parts_by_id.values())

    if discovery_state.effective_since_ts is not None:
        parent_parts = _filter_cbom_parent_parts(
            parent_parts, discovery_state.effective_since_ts
        )
        context.log.info(
            "CBOM incremental parent filter applied | candidates=%s since_ts=%s",
            len(parent_parts),
            discovery_state.effective_since_ts,
        )

    context.log.info(
        "CBOM parent discovery finished | parents=%s queries=%s "
        "show_archived=%s parent_limit_reached=%s",
        len(parent_parts),
        len(search_queries),
        settings.show_archived,
        parent_limit_reached,
    )
    return parent_parts, parent_limit_reached


def _fetch_cbom_part_graph(
    graphql_client: LightSourceCbomGraphQL,
    settings: _CbomPipelineOptions,
    part_id: str,
) -> dict[str, Any]:
    """Fetch one part graph with the standard retry behavior."""

    def _fetch() -> dict[str, Any]:
        return graphql_client.fetch_part_graph(part_id, settings.page_sizes)

    return safe_api_call(
        _fetch,
        COMMON_MAX_RETRIES,
        backoff_seconds=COMMON_BACKOFF_SECONDS,
    )


def _fetch_cbom_part_graphs_for_batch(
    graphql_client: LightSourceCbomGraphQL,
    settings: _CbomPipelineOptions,
    part_ids: list[str],
) -> list[tuple[str, dict[str, Any]]]:
    """Fetch a batch of part graphs, optionally in parallel."""
    if settings.fetch_workers <= 1 or len(part_ids) <= 1:
        return [
            (
                part_id,
                _fetch_cbom_part_graph(graphql_client, settings, part_id),
            )
            for part_id in part_ids
        ]

    fetch_workers = min(settings.fetch_workers, len(part_ids))
    worker_local = threading.local()

    def _fetch_with_worker_client(part_id: str) -> dict[str, Any]:
        worker_client = getattr(worker_local, "client", None)
        if worker_client is None:
            worker_client = LightSourceCbomGraphQL()
            worker_local.client = worker_client
        return _fetch_cbom_part_graph(
            worker_client,
            settings,
            part_id,
        )

    results: list[tuple[str, dict[str, Any]]] = []
    with ThreadPoolExecutor(max_workers=fetch_workers) as executor:
        futures = {
            executor.submit(_fetch_with_worker_client, part_id): part_id
            for part_id in part_ids
        }
        for future in as_completed(futures):
            part_id = futures[future]
            results.append((part_id, future.result()))
    return results


def _queue_cbom_children(
    part_graph: dict[str, Any],
    queue: list[str],
    queued_ids: set[str],
    processed_ids: set[str],
) -> None:
    """Queue unseen child part identifiers for breadth-first traversal."""
    for child_part_id, _child_external_id in _collect_child_part_refs(
        part_graph
    ):
        if not child_part_id or child_part_id in processed_ids:
            continue
        if child_part_id not in queued_ids:
            queue.append(child_part_id)
            queued_ids.add(child_part_id)


def _traverse_cbom_parts(
    context: AssetExecutionContext,
    graphql_client: LightSourceCbomGraphQL,
    settings: _CbomPipelineOptions,
    parent_parts: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Fetch BOM parent parts and their descendants breadth-first."""

    queue: list[str] = []
    queued_ids: set[str] = set()
    for part in parent_parts:
        part_id = str(part.get("id") or "").strip()
        if not part_id:
            continue
        queue.append(part_id)
        queued_ids.add(part_id)

    extracted_parts: list[dict[str, Any]] = []
    processed_ids: set[str] = set()

    while queue:
        batch = queue[: settings.batch_size]
        queue = queue[settings.batch_size :]
        context.log.info(
            "CBOM fetch batch started | batch_size=%s remaining=%s fetch_workers=%s",
            len(batch),
            len(queue),
            settings.fetch_workers,
        )
        fetch_part_ids = [
            part_id for part_id in batch if part_id not in processed_ids
        ]
        for part_id, part_graph in _fetch_cbom_part_graphs_for_batch(
            graphql_client,
            settings,
            fetch_part_ids,
        ):
            processed_ids.add(part_id)
            if not settings.show_archived and bool(
                part_graph.get("archived", False)
            ):
                continue
            if _has_snowflake_source(part_graph):
                continue

            extracted_parts.append(part_graph)
            _queue_cbom_children(
                part_graph,
                queue,
                queued_ids,
                processed_ids,
            )

    context.log.info(
        "CBOM extraction finished | parts=%s distinct_part_ids=%s",
        len(extracted_parts),
        len(processed_ids),
    )
    return extracted_parts


def _extract_cbom_parts(
    context: AssetExecutionContext,
    settings: _CbomPipelineOptions,
    snowflake: SnowflakeResource | None = None,
    snowflake_conn: Any | None = None,
) -> _CbomExtractionResult:
    """Extract all in-scope CBOM parts from LightSource."""
    graphql_client = LightSourceCbomGraphQL()
    if (
        snowflake is not None
        and snowflake_conn is None
        and not settings.dry_run
        and not settings.full_refresh
    ):
        with snowflake.get_connection() as discovery_conn:
            parent_parts, parent_limit_reached = _discover_cbom_parent_parts(
                context,
                graphql_client,
                settings,
                snowflake_conn=discovery_conn,
            )
    else:
        parent_parts, parent_limit_reached = _discover_cbom_parent_parts(
            context,
            graphql_client,
            settings,
            snowflake_conn=snowflake_conn,
        )
    extracted_parts = _traverse_cbom_parts(
        context,
        graphql_client,
        settings,
        parent_parts,
    )
    return _CbomExtractionResult(
        part_graphs=extracted_parts,
        parent_count=len(parent_parts),
        parent_limit_reached=parent_limit_reached,
        parent_state_rows=_build_cbom_parent_state_rows(parent_parts),
    )


def _collect_child_part_refs(
    part_graph: dict[str, Any],
) -> set[tuple[str, str]]:
    """Collect distinct child part identifiers referenced by a part graph."""
    child_refs: set[tuple[str, str]] = set()
    for revision in part_graph.get("revisions", []):
        for edge in revision.get("activeSubcomponents", {}).get("edges", []):
            node = edge.get("node", {})
            child_part = (
                node.get("childPartRevision", {}).get("part", {}) or {}
            )
            child_part_id = str(child_part.get("id") or "").strip()
            child_external_id = str(child_part.get("externalId") or "").strip()
            if child_part_id:
                child_refs.add((child_part_id, child_external_id))

        for edge in revision.get("hierarchicalSubcomponentEntries", {}).get(
            "edges", []
        ):
            node = edge.get("node", {})
            child_part = (
                node.get("subcomponent", {})
                .get("childPartRevision", {})
                .get("part", {})
                or {}
            )
            child_part_id = str(child_part.get("id") or "").strip()
            child_external_id = str(child_part.get("externalId") or "").strip()
            if child_part_id:
                child_refs.add((child_part_id, child_external_id))
    return child_refs


CBOM_LANDING_KEY_COLUMNS = {
    CBOM_RAW_TABLE: ["part_id"],
    CBOM_PART_TABLE: ["part_id"],
    CBOM_REVISION_TABLE: ["part_revision_id"],
    CBOM_REVISION_DIFF_TABLE: [
        "base_revision_id",
        "compare_revision_id",
        "field_name",
    ],
    CBOM_PROPERTY_TABLE: [
        "part_revision_id",
        "property_id",
        "property_metadata_id",
    ],
    CBOM_EDGE_TABLE: [
        "parent_part_revision_id",
        "subcomponent_id",
        "child_part_revision_id",
    ],
    CBOM_HIERARCHY_TABLE: [
        "root_part_revision_id",
        "hierarchy_index",
        "subcomponent_id",
        "child_part_revision_id",
    ],
}

CBOM_LANDING_SCOPE_COLUMNS = {
    CBOM_REVISION_DIFF_TABLE: ["base_revision_id", "compare_revision_id"],
    CBOM_PROPERTY_TABLE: ["part_revision_id"],
    CBOM_EDGE_TABLE: ["parent_part_revision_id"],
    CBOM_HIERARCHY_TABLE: ["root_part_revision_id"],
}


def _write_cbom_tables(
    snowflake: SnowflakeResource,
    table_frames: dict[str, pd.DataFrame],
) -> None:
    """Create CBOM landing tables when absent and replace changed keys."""
    revision_ids = (
        table_frames[CBOM_REVISION_TABLE]["part_revision_id"]
        .dropna()
        .astype(str)
        .loc[lambda values: values.ne("")]
        .unique()
        .tolist()
    )
    with snowflake.get_connection() as connection:
        snowflake_client = LightSourceSnowflake(connection)
        for table_name, dataframe in table_frames.items():
            snowflake_client.replace_rows_by_key(
                dataframe,
                table_name,
                CBOM_LANDING_KEY_COLUMNS[table_name],
                scope=(
                    ReplaceRowsScope(
                        CBOM_LANDING_SCOPE_COLUMNS[table_name],
                        revision_ids,
                    )
                    if table_name in CBOM_LANDING_SCOPE_COLUMNS
                    else None
                ),
            )


@asset(
    name="lightsource_cbom_sync",
    group_name=GROUP_NAME,
    config_schema=CBOM_PIPELINE_CONFIG,
)
def lightsource_cbom_pipeline(
    context: AssetExecutionContext,
    snowflake: SnowflakeResource,
) -> MaterializeResult:
    """CBOM item, revision, property, and hierarchy data extracted from
    LightSource into Snowflake."""
    started_at = time.perf_counter()
    settings = _parse_cbom_pipeline_options(context.op_config or {})

    with snowflake.get_connection() as _sf_conn:
        snowflake_item_lookup = _fetch_snowflake_item_lookup(_sf_conn)
    context.log.info(
        "CBOM Snowflake item enrichment lookup | known_skus=%s",
        len(snowflake_item_lookup),
    )

    extraction = _extract_cbom_parts(context, settings, snowflake=snowflake)
    extract_ts_utc = datetime.now(timezone.utc).isoformat()
    table_frames = flatten_cbom_payloads(
        extraction.part_graphs,
        extract_ts_utc=extract_ts_utc,
        run_id=context.run_id,
        snowflake_item_lookup=snowflake_item_lookup,
    )

    if not settings.dry_run:
        _write_cbom_tables(snowflake, table_frames)
        latest_seen_ts = latest_cbom_timestamp(extraction.part_graphs)
        with snowflake.get_connection() as _parent_state_conn:
            parent_state_client = LightSourceSnowflake(_parent_state_conn)
            parent_state_client.upsert_cbom_parent_states(
                extraction.parent_state_rows,
                context.run_id,
            )
        if latest_seen_ts is not None and not extraction.parent_limit_reached:
            with snowflake.get_connection() as _state_conn:
                state_client = LightSourceSnowflake(_state_conn)
                state_client.ensure_state_table()
                state_client.upsert_state_timestamp(
                    entity_name="cbom",
                    last_success_ts_utc=latest_seen_ts,
                    run_id=context.run_id,
                )
        elif extraction.parent_limit_reached:
            context.log.warning(
                "CBOM parent cap reached; landing data was written but "
                "cbom watermark was not advanced | max_parent_parts_per_run=%s",
                settings.max_parent_parts_per_run,
            )

    duration_seconds = round(time.perf_counter() - started_at, 3)
    context.log.info(
        (
            "LightSource CBOM extraction completed | parents=%s parts=%s "
            "revisions=%s revision_diffs=%s properties=%s edges=%s "
            "hierarchy=%s dry_run=%s"
        ),
        extraction.parent_count,
        len(table_frames[CBOM_PART_TABLE].index),
        len(table_frames[CBOM_REVISION_TABLE].index),
        len(table_frames[CBOM_REVISION_DIFF_TABLE].index),
        len(table_frames[CBOM_PROPERTY_TABLE].index),
        len(table_frames[CBOM_EDGE_TABLE].index),
        len(table_frames[CBOM_HIERARCHY_TABLE].index),
        settings.dry_run,
    )
    return MaterializeResult(
        metadata={
            "parent_part_count": extraction.parent_count,
            "part_count": len(table_frames[CBOM_PART_TABLE].index),
            "revision_count": len(table_frames[CBOM_REVISION_TABLE].index),
            "revision_diff_count": len(
                table_frames[CBOM_REVISION_DIFF_TABLE].index
            ),
            "property_count": len(table_frames[CBOM_PROPERTY_TABLE].index),
            "bom_edge_count": len(table_frames[CBOM_EDGE_TABLE].index),
            "bom_hierarchy_count": len(
                table_frames[CBOM_HIERARCHY_TABLE].index
            ),
            "duration_seconds": duration_seconds,
            "dry_run": str(settings.dry_run),
            "table_prefix": CBOM_TABLE_PREFIX,
            "parent_limit_reached": str(extraction.parent_limit_reached),
            "max_parent_parts_per_run": settings.max_parent_parts_per_run,
        }
    )
