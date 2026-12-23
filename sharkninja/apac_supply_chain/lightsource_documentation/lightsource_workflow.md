# LightSource Workflow (APAC Supply Chain)

High-level technical documentation for APAC LightSource synchronization.
This document explains the design, data flow, and implementation rationale.

---

## Overview

The APAC LightSource workflow synchronizes supplier and item master data from
Snowflake into LightSource using GraphQL APIs. The implementation is designed
for incremental operation, idempotent updates, and controlled API utilization.

Primary assets:
- `lightsource_supplier_delta_sync`
- `lightsource_item_delta_sync`

Primary jobs:
- `apac_lightsource_supplier_sync_job`
- `apac_lightsource_item_sync_job`

Primary schedules (Asia/Shanghai):
- Supplier sync at `22:00` daily (`0 22 * * *`)
- Item sync at `23:00` daily (`0 23 * * *`)

---

## Goals and Design Principles

1. Synchronize source-of-truth Snowflake records into LightSource consistently.
2. Avoid unnecessary writes through hash gating and compare-before-update.
3. Keep external API usage bounded with batching and retry controls.
4. Maintain predictable behavior under transient dependency failures.
5. Preserve observability through structured Dagster metadata and log signals.

---

## Architecture

```
Snowflake source SQL
  - apac_supply_chain/sql/supplier.sql
  - apac_supply_chain/sql/item.sql
            |
            v
Extraction and normalization
            |
            v
Delta controls
  - item watermark filter (incremental window)
  - supplier/item hash gates (payload-level dedupe)
            |
            v
Generic sync engine (entity-agnostic)
  - build source payload
  - search target record
  - create if missing
  - compare source vs target
  - update only mismatched fields
            |
            v
LightSource GraphQL transport
  - headers/auth normalization
  - retry with backoff and 429 handling
  - request-id propagation
            |
            v
State persistence
  - LS_DELTA_SYNC_STATE
  - LS_ITEM_DELTA_HASH_STATE
  - LS_SUPPLIER_DELTA_HASH_STATE
```

---

## Module and File Layout

Assets:
- `sharkninja/apac_supply_chain/assets/lightsource_item_pipeline.py`
- `sharkninja/apac_supply_chain/assets/lightsource_supplier_pipeline.py`

Core resources:
- `sharkninja/apac_supply_chain/resources/lightsource_util.py`
- `sharkninja/apac_supply_chain/resources/lightsource_item_graphql.py`
- `sharkninja/apac_supply_chain/resources/lightsource_supplier_graphql.py`
- `sharkninja/apac_supply_chain/resources/lightsource_hash_state.py`
- `sharkninja/apac_supply_chain/resources/lightsource_snowflake.py`

Configuration constants:
- `sharkninja/apac_supply_chain/light_source_constant.py`

Job and schedule wiring:
- `sharkninja/apac_supply_chain/definitions.py`

Source SQL:
- `sharkninja/apac_supply_chain/sql/item.sql`
- `sharkninja/apac_supply_chain/sql/supplier.sql`

---

## Data Flow

### Supplier synchronization

1. Load source records from `supplier.sql`.
2. Normalize keys and values.
3. Aggregate rows by supplier external ID into a single payload.
4. Optionally hash-gate unchanged payloads.
5. For each candidate payload:
- Lookup by external ID.
- Create when absent.
- Build target representation and compare.
- Update only mismatched fields.
6. Persist changed hash entries after successful run.

Detailed supplier execution sequence:
1. `LightSourceSnowflake.fetch_data(SUPPLIER_SQL_PATH)` executes source SQL.
2. `convert_to_dict` converts Snowflake rows to lower-cased dictionary keys.
3. `_map_supplier_inputs` groups rows by `external_id` and merges:
- Custom properties.
- Known properties.
- Contacts (with test-domain email dedupe logic).
4. If `hash_skip_enabled` is true:
- `_ensure_supplier_hash_state_table` creates state table if missing.
- `_build_hash_filtered_supplier_rows` computes hash per payload.
- Existing hashes are loaded by key and unchanged payloads are dropped.
5. `sync_lightsource_records` iterates by configured `batch_size`.
6. For each payload in sync loop:
- `search_supplier(external_id)`.
- `create_supplier` when missing, otherwise `update_supplier`.
- Comparison is `normalize_data(source)` vs normalized target payload.
- Only mismatch fields are sent to update path.
7. After successful run and when hashes changed:
- `_persist_supplier_hash_state` calls `upsert_hash_state_bulk_mode`.

### Item synchronization

1. Determine extraction mode:
- Incremental mode reads prior watermark state.
- Full extract mode is used when configured or when incremental read fails.
2. Load source records from `item.sql`.
3. Optionally hash-gate unchanged item payloads.
4. For each candidate payload:
- Lookup by external ID.
- Create or update via item sync transaction APIs.
- Commit and validate transaction outcome.
5. Persist watermark and changed hashes after successful run.

Detailed item execution sequence:
1. `_parse_item_pipeline_options` resolves run options.
2. `_load_item_records_and_state` opens Snowflake connection.
3. Item source extraction path:
- Incremental path reads watermark from sync state table.
- Effective watermark can be shifted back by `incremental_lookback_minutes`.
- `_fetch_rows_with_incremental` filters rows where watermark column value is
  greater than effective since timestamp.
- If incremental read fails, fallback runs full source extraction.
4. Hash gate path (if enabled):
- `_ensure_item_hash_state_table` ensures item hash state table exists.
- `_build_hash_filtered_item_rows` computes hash for each mapped item payload.
- Unchanged hashes are skipped from API sync candidate set.
5. `_run_item_sync` invokes generic `sync_lightsource_records`.
6. Item create and update are executed through item sync transaction GraphQL:
- Begin transaction.
- Upload part batch.
- Commit transaction.
- Validate success states (`DONE`, `COMMITTED`).
7. On successful non-dry run:
- Persist latest item watermark into sync state table.
- Persist changed hashes using row mode or bulk mode based on threshold.

---

## State Model

### Fully-qualified table naming

All workflow state tables are created in:
`APAC_SNOWFLAKE_DATABASE.APAC_SNOWFLAKE_SCHEMA`.

Concrete names:
- `APAC_SNOWFLAKE_DATABASE.APAC_SNOWFLAKE_SCHEMA.LS_DELTA_SYNC_STATE`
- `APAC_SNOWFLAKE_DATABASE.APAC_SNOWFLAKE_SCHEMA.LS_ITEM_DELTA_HASH_STATE`
- `APAC_SNOWFLAKE_DATABASE.APAC_SNOWFLAKE_SCHEMA.LS_SUPPLIER_DELTA_HASH_STATE`

Bulk hash upsert temporary stage table prefixes:
- `APAC_SNOWFLAKE_DATABASE.APAC_SNOWFLAKE_SCHEMA.LS_ITEM_DELTA_HASH_STAGE`
- `APAC_SNOWFLAKE_DATABASE.APAC_SNOWFLAKE_SCHEMA.LS_SUPPLIER_DELTA_HASH_STAGE`

Stage table names are run-scoped and include sanitized run-id and a timestamp
suffix. They are dropped after merge completion.

### Watermark state table: `LS_DELTA_SYNC_STATE`

Purpose:
- Stores last successful processing timestamp for incremental item extraction.

Key columns:
- `entity_name`
- `last_success_ts_utc`
- `last_run_id`
- `updated_ts_utc`
- `_loaded_at`

Behavior:
- Item extraction uses this state when `full_refresh` is false.
- If state read fails, pipeline falls back to full extraction.
- State upsert uses MERGE on `entity_name`.
- `last_success_ts_utc` is only advanced after successful item sync.

### Hash state tables

- `LS_ITEM_DELTA_HASH_STATE`
- `LS_SUPPLIER_DELTA_HASH_STATE`

Purpose:
- Persist payload hashes by record key to skip unchanged payloads.

Key columns:
- `record_key`
- `payload_hash`
- `last_run_id`
- `updated_ts_utc`
- `_loaded_at`

Behavior:
- When hash state is unavailable, sync continues without hash optimization.
- Hash table upsert key is `record_key`.
- Payload hash is SHA-256 of normalized payload JSON with sorted keys.
- `_loaded_at` is system-populated via default current timestamp.

### Column-level semantics for state tables

`LS_DELTA_SYNC_STATE`:
- `entity_name`: logical stream key (`item` currently used).
- `last_success_ts_utc`: watermark used for incremental extraction.
- `last_run_id`: Dagster run id that performed the state write.
- `updated_ts_utc`: write/update timestamp of the state row.
- `_loaded_at`: ingestion audit timestamp for state table row creation.

`LS_ITEM_DELTA_HASH_STATE` and `LS_SUPPLIER_DELTA_HASH_STATE`:
- `record_key`: external identifier used to match source and state rows.
- `payload_hash`: deterministic hash for change detection.
- `last_run_id`: Dagster run id that last updated this hash.
- `updated_ts_utc`: timestamp of latest hash update.
- `_loaded_at`: ingestion audit timestamp for row creation.

---

## Hashing and Change Detection

Change detection pipeline:
1. Source row is mapped to canonical API payload.
2. Payload is normalized through shared normalization rules:
- Key string normalization.
- Type and textual normalization.
- Stable ordering for deterministic serialization.
3. Normalized payload is serialized with sorted keys.
4. SHA-256 digest is computed and compared to stored hash by `record_key`.

Implication:
- Any source change that affects mapped payload content changes hash and forces
  candidate inclusion in sync.

---

## Detailed Supplier Mapping Notes

Supplier payload composition includes:
1. Identity fields:
- `external_id` from configured supplier id columns.
- `display_name` from configured display-name columns.
2. Custom properties:
- Derived from non-excluded source columns.
- Labels generated from column names.
3. Known properties:
- Website, industry, status, founded year, size, specialties.
4. Contacts:
- Multiple source contact roles are supported.
- Contacts are merged by normalized identity keys.
- Test-prefixed email domains are normalized during dedupe.

Supplier updates are split into:
1. Company update (name and external id).
2. Known/custom property set operations.
3. Contact create or update operations.

---

## Detailed Item Mapping Notes

Item payload composition includes:
1. Identity fields:
- `externalId`, `num`, and `name` resolved from prioritized source columns.
2. Classification:
- `category` resolved from item category, defaulting to `GENERAL`.
- `programs` derived from source category and program values.
3. Properties:
- Prefer explicit properties payload when present.
- Fallback to configured custom-property source columns.
4. Subcomponents:
- Parsed from explicit subcomponents fields when present.

Item target comparison includes:
1. Revision-level fields (name, num, notes, quantity semantics).
2. Category and program membership.
3. Custom properties with number/string normalization logic.
4. Subcomponents with quantity and child external id matching.

---

## Synchronization Semantics

### Record identity

- Supplier identity key: `external_id`
- Item identity key: `externalId`

### Write strategy

- Create when target record does not exist.
- Compare normalized source/target payloads when target exists.
- Update only fields that differ.

### Idempotency model

Idempotency is achieved through:
1. Stable external identifiers.
2. Deterministic normalization.
3. Hash-based unchanged-record skipping.
4. Compare-before-update behavior.

---

## API Integration Behavior

LightSource communication is GraphQL-based and centralized through reusable
clients.

### Transport behavior

- Endpoint normalization supports domain or URL style inputs.
- Authentication headers are standardized from configured options.
- `x-request-id` and related IDs are captured when present.

### Retry behavior

- Retries transient HTTP and connection errors.
- Handles HTTP 429 using `Retry-After` where available.
- Uses exponential backoff for retryable cases.

### Item transaction behavior

Item writes use sync transaction flow:
1. Begin transaction.
2. Upload batch payload.
3. Commit transaction.
4. Validate commit state (`DONE`/`COMMITTED` success states).

---

## Configuration Surface

### Supplier asset config

- `batch_size`
- `dry_run`
- `hash_skip_enabled`

### Item asset config

- `batch_size`
- `dry_run`
- `full_refresh`
- `since_ts`
- `incremental_lookback_minutes`
- `hash_skip_enabled`
- `hash_bulk_upsert_threshold`

### CBOM asset config

The `lightsource_cbom_sync` asset accepts the following options. Values shown
are the defaults used when an option is omitted:

- `batch_size` (`100`): Number of part graphs fetched per traversal batch.
- `fetch_workers` (`1`): Parallel GraphQL fetch workers. Set above `1` only
  when additional API concurrency is appropriate.
- `dry_run` (`false`): Extracts and transforms data but skips Snowflake
  landing-table and state writes. Dry runs do not create or read CBOM state
  tables.
- `full_refresh` (`false`): Disables persisted watermark and completed-parent
  filtering for a complete parent search.
- `since_ts` (empty): Optional ISO timestamp lower bound for parent discovery.
  When provided, it takes precedence over the persisted CBOM watermark.
- `incremental_lookback_minutes` (`0`): Moves the effective timestamp backward
  by this many minutes to cover late-arriving updates.
- `search_queries` (empty): Optional parent external IDs or search terms. An
  empty list searches all eligible parents; supplied terms are trimmed and
  empty terms are ignored.
- `max_parent_parts_per_run` (`100`): Maximum number of parent roots selected
  per run. `0` means no cap. If the cap is reached, landing data is written but
  the CBOM watermark is not advanced.
- `part_search_page_size` (`200`): Parent-search page size.
- `revision_page_size` (`200`): Revision connection page size.
- `custom_property_page_size` (`200`): Custom-property connection page size.
- `subcomponent_page_size` (`500`): Active-subcomponent connection page size.
- `hierarchy_page_size` (`2000`): Hierarchy connection page size.
- `show_archived` (`false`): Includes archived parts when enabled.
- `with_subcomponents_only` (`true`): Restricts parent discovery to parts
  with subcomponents when enabled.

In incremental mode, parent search is ordered by updated date descending and
stops at records older than the effective timestamp. The effective timestamp
is selected from `since_ts` when configured, otherwise from the persisted CBOM
watermark; the lookback is then applied. Successfully processed parent
versions are tracked separately so unchanged parents can be skipped. A normal
run advances the watermark only after landing and state updates succeed.

### Common behavior flags

- `dry_run=true` prevents external write operations.
- `full_refresh=true` bypasses incremental watermark filtering for items.
- To backfill the LightSource `source=snowflake` property for existing items,
  run the item asset once with both `full_refresh=true` and
  `hash_skip_enabled=false`. This sends all current Snowflake items through
  the existing create-or-update workflow without changing CBOM extraction.

---

## Observability and Output Metadata

Both assets emit structured materialization metadata, including:
- Row-level counters (`processed`, `inserted`, `updated`, `skipped`, `failed`)
- Duration
- Dry-run indicator
- Hash gate counters (`hash_skipped_count`, `hash_changed_count`)
- Watermark column where applicable
- Request identifiers when available

This metadata supports trend analysis for throughput, data change rates, and
API pressure over time.

---

## Performance Characteristics

1. Hash gating reduces redundant GraphQL calls for stable records.
2. Batch processing bounds per-request payload size.
3. Incremental extraction reduces item candidate set size.
4. Bulk hash upsert mode is used for larger changed-hash sets.

Primary scaling factors:
- Source row volume per run.
- Percentage of changed records.
- External API latency and throttling behavior.

---

## Failure and Degradation Strategy

The workflow favors continuity of synchronization while preserving visibility of
partial failures.

Key patterns:
1. Row-level failures are counted and logged without aborting all processing.
2. State/hash access issues degrade to less optimized modes.
3. GraphQL transport retries handle transient faults.
4. Explicit failure counters and metadata make partial outcomes visible.

Tradeoff:
- This approach prioritizes progress and recoverability over strict fail-fast
  behavior in state-dependent steps.

---

## Operational Validation Queries

Replace `<APAC_DB>` and `<APAC_SCHEMA>` with active values.

Watermark state snapshot:

```sql
SELECT entity_name, last_success_ts_utc, last_run_id, updated_ts_utc, _loaded_at
FROM <APAC_DB>.<APAC_SCHEMA>.LS_DELTA_SYNC_STATE
ORDER BY updated_ts_utc DESC;
```

Item hash-state freshness:

```sql
SELECT COUNT(*) AS row_count, MAX(updated_ts_utc) AS max_updated_ts
FROM <APAC_DB>.<APAC_SCHEMA>.LS_ITEM_DELTA_HASH_STATE;
```

Supplier hash-state freshness:

```sql
SELECT COUNT(*) AS row_count, MAX(updated_ts_utc) AS max_updated_ts
FROM <APAC_DB>.<APAC_SCHEMA>.LS_SUPPLIER_DELTA_HASH_STATE;
```

Duplicate key check (item hash state):

```sql
SELECT record_key, COUNT(*) AS c
FROM <APAC_DB>.<APAC_SCHEMA>.LS_ITEM_DELTA_HASH_STATE
GROUP BY record_key
HAVING COUNT(*) > 1
ORDER BY c DESC;
```

---

## Known Workflow Boundaries

1. Supplier incremental filtering is hash-based, not timestamp-window based.
2. Item incremental filtering depends on source watermark field availability.
3. State persistence occurs after successful sync outcomes.
4. Source SQL shape changes can affect payload diffs and write volume.

---

## Summary

The APAC LightSource workflow is a delta-oriented synchronization design with
clear separation of responsibilities:
- Source extraction and normalization in assets.
- Generic record-sync semantics in shared utilities.
- Entity-specific GraphQL operations in dedicated clients.
- Incremental and hash state persisted in Snowflake tables.

This structure keeps behavior predictable, reduces redundant writes, and
supports maintainable evolution of supplier and item synchronization logic.
