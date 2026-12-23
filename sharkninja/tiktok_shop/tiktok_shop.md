# TikTok Shop

Dagster pipelines that pull thirteen TikTok Shop Open API datasets for 30 storefronts into a per-shop Snowflake schema.

---

## Overview

Every storefront is one entry in `constants.SHOPS`. That entry declares the shop's region, brand, credential variable names, and its `datasets` footprint; `assets.main.build_shop` derives the shop's assets and jobs from it, and `definitions.py` derives the schedules and sensors. Adding a storefront is a `constants.py` change only, and narrowing or widening one later is an edit to its `datasets` tuple.

Each dataset runs the same four-asset chain: download JSON from the API to local disk, mirror that directory to an environment-scoped S3 prefix, create the Snowflake table and an external stage over that prefix, then load the stage into the table. Products is the only dataset rebuilt from a whole-catalogue snapshot; every other dataset downloads a window or a narrowed item set and merges it, so Snowflake keeps history the API can no longer serve.

30 storefronts x 13 datasets = 390 jobs, 300 schedules, 90 sensors, 1,620 assets, and 270 asset checks.

### Storefronts

All 30 shops carry the same thirteen-dataset footprint. What varies is not *what* a shop ingests but *which app signs* it: every storefront holds two TikTok app registrations, and `constants.CX_DATASETS` names the datasets the CX app serves.

| Region | Brands |
|--------|--------|
| US | Ninja Kitchen, Shark Home, Shark Beauty |
| UK | Ninja Kitchen, Shark Home, Shark Beauty |
| DE | Ninja Kitchen, Shark Clean, Shark Beauty |
| FR | Ninja Kitchen, Shark Beauty, Shark Home |
| ES | Ninja Kitchen, Shark Beauty, Shark Home |
| IT | Ninja Kitchen, Shark Clean, Shark Beauty |
| MX | Ninja Kitchen, Shark Home, Shark Beauty |
| PL | Ninja Kitchen, Shark Clean, Shark Beauty |
| BE | Ninja Kitchen, Shark Home, Shark Beauty |
| NL | Ninja Kitchen, Shark Home, Shark Beauty |

### Naming

Every name derives from the shop's `region` and `brand`.

| Layer | Pattern | Example |
|-------|---------|---------|
| Snowflake schema | `TIKTOK_SHOP_{REGION}_{BRAND}` | `TIKTOK_SHOP_US_NINJA_KITCHEN` |
| Tables | dataset name | `ORDERS`, `PRODUCTS` |
| Stages | `{DATASET}_STAGE` | `ORDERS_STAGE` |
| S3 | `{env}/tiktok_shop/{region}/{brand}/{dataset}/` | `prod/tiktok_shop/us/ninja_kitchen/orders/` |
| Assets | `{region}_{brand}_{asset}` | `us_ninja_kitchen_order_files` |
| Jobs (D2C) | `tiktok_shop_{region}_{brand}_{dataset}_job` | `tiktok_shop_us_ninja_kitchen_orders_job` |
| Jobs (CX) | `tiktok_shop_{region}_{brand}_{dataset_without_api_version}_cx_job` | `tiktok_shop_us_ninja_kitchen_shop_performance_cx_job` (from `shop_performance_202609`) |
| Schedules and sensors | same stem, `_schedule` or `_sensor` | `tiktok_shop_us_ninja_kitchen_orders_schedule` |

### Data Sources

| Dataset | Endpoint | Method | Description |
|---------|----------|--------|-------------|
| Token refresh | `auth.tiktok-shops.com/api/v2/token/refresh` | GET | Exchanges the stored refresh token for a fresh access token, once per run |
| Orders | [`/order/202309/orders/search`](https://partner.tiktokshop.com/docv2/page/get-order-list-202309) | POST | Order records, walked over an `update_time` window |
| Products | `/product/202309/products/search` | POST | Whole-catalogue product snapshot |
| Returns | [`/return_refund/202309/returns/search`](https://partner.tiktokshop.com/docv2/page/search-returns-202309) | POST | Return and refund records, walked over an `update_time` window |
| Shop performance | `/analytics/202609/shop/performance` | GET | Shop-level daily metrics, whole window in one request |
| Customer service performance | `/customer_service/202407/performance` | GET | Shop-level daily support metrics. Takes **no granularity parameter**, so the window is walked one day at a time |
| Conversations (list) | `/customer_service/202309/conversations` | GET | Customer-service conversations, each carrying its newest message. **Row-capped at 1,000** with no date parameter, so the whole list is walked every run |
| Messages (detail) | `/customer_service/202309/conversations/{conversation_id}/messages` | GET | One paginated walk per conversation, returning every message in it |
| Product performance funnel | `/analytics/202605/shop_products/performance` | GET | Per-product traffic and conversion metrics, fetched one day at a time |
| Video performance funnel | `/analytics/202605/shop_videos/performance` | GET | Per-video traffic and conversion metrics, fetched one day at a time |
| Video performance (list) | [`/analytics/202509/shop_videos/performance`](https://partner.tiktokshop.com/docv2/page/get-shop-video-performance-list-202509) | GET | Per-video daily metrics, fetched one day at a time |
| Video performance (detail) | `/analytics/202509/shop_videos/{video_id}/performance` | GET | One call per video, returning every daily interval in the window |
| SKU performance (list) | [`/analytics/202509/shop_skus/performance`](https://partner.tiktokshop.com/docv2/page/get-shop-sku-performance-list-202509) | GET | Per-SKU daily metrics, fetched one day at a time |
| SKU performance (detail) | [`/analytics/202509/shop_skus/{sku_id}/performance`](https://partner.tiktokshop.com/docv2/page/get-shop-sku-performance-202509) | GET | One call per SKU, returning every daily interval in the window |

All API paths except the token refresh are served from `https://open-api.tiktokglobalshop.com`. Endpoints left as plain code above have no confirmed upstream reference page.

---

## Architecture

Asset names below are shown without their `{region}_{brand}_` prefix; every shop registers its own copy of each.

### Transactional and funnel datasets

```mermaid
flowchart LR
    TOK["access_token"]
    TOKCX["access_token_cx"]

    subgraph Extract["Extract (API to local JSON)"]
        OF["order_files"]
        PF["product_files"]
        RF["return_files"]
        SPF2["shop_performance_202609_files"]
        CSPF["customer_service_performance_202407_files"]
        PPFF["product_performance_funnel_files"]
        VPFF["video_performance_funnel_files"]
    end

    subgraph Land["Land (local to S3)"]
        OS3["orders_in_s3"]
        PS3["products_in_s3"]
        RS3["returns_in_s3"]
        SPS3B["shop_performance_202609_in_s3"]
        CSPS3["customer_service_performance_202407_in_s3"]
        PPFS3["product_performance_funnel_in_s3"]
        VPFS3["video_performance_funnel_in_s3"]
    end

    subgraph Stage["Stage (CREATE TABLE + CREATE STAGE)"]
        OST["snowflake_stage_and_table"]
        PST["snowflake_product_stage_and_table"]
        RST["snowflake_return_stage_and_table"]
        SPSTB["shop_performance_202609_snowflake_stage_and_table"]
        CSPST["customer_service_performance_202407_snowflake_stage_and_table"]
        PPFST["product_performance_funnel_snowflake_stage_and_table"]
        VPFST["video_performance_funnel_snowflake_stage_and_table"]
    end

    subgraph Load["Load"]
        OL["load_orders_to_snowflake (MERGE on id)"]
        PL["load_products_to_snowflake (INSERT OVERWRITE on id)"]
        RL["load_returns_to_snowflake (MERGE on return_id)"]
        SPLB["load_shop_performance_202609_to_snowflake (MERGE on date)"]
        CSPL["load_customer_service_performance_202407_to_snowflake (MERGE on support_date)"]
        PPFL["load_product_performance_funnel_to_snowflake (MERGE on id + date)"]
        VPFL["load_video_performance_funnel_to_snowflake (MERGE on id + date)"]
    end

    TOK --> OF --> OS3 --> OST --> OL
    TOK --> PF --> PS3 --> PST --> PL
    TOK --> RF --> RS3 --> RST --> RL
    TOKCX --> SPF2 --> SPS3B --> SPSTB --> SPLB
    TOKCX --> CSPF --> CSPS3 --> CSPST --> CSPL
    TOK --> PPFF --> PPFS3 --> PPFST --> PPFL
    TOK --> VPFF --> VPFS3 --> VPFST --> VPFL
```

### Analytics 202509 datasets

The two detail chains have no schedule. Each is fired by an `asset_sensor` watching that same shop's list load asset, so a detail run always reads a list that was refreshed by the run that triggered it.

```mermaid
flowchart LR
    TOK["access_token"]

    subgraph Extract["Extract"]
        VPF2["video_performance_files"]
        VPDF["video_performance_detail_files"]
        SPF["sku_performance_files"]
        SPDF["sku_performance_detail_files"]
    end

    subgraph Land["Land"]
        VPS3["video_performance_in_s3"]
        VPDS3["video_performance_detail_in_s3"]
        SPS3["sku_performance_in_s3"]
        SPDS3["sku_performance_detail_in_s3"]
    end

    subgraph Stage["Stage"]
        VPST["snowflake_video_performance_stage_and_table"]
        VPDST["snowflake_video_performance_detail_stage_and_table"]
        SPST["sku_performance_stage_and_table"]
        SPDST["sku_performance_detail_stage_and_table"]
    end

    subgraph Load["Load"]
        VPL["load_video_performance_to_snowflake (MERGE on id + date)"]
        VPDL["load_video_performance_detail_to_snowflake (MERGE on video_id)"]
        SPL["load_sku_performance_to_snowflake (MERGE on id + date)"]
        SPDL["load_sku_performance_detail_to_snowflake (MERGE on sku_id)"]
    end

    TOK --> VPF2 --> VPS3 --> VPST --> VPL
    TOK --> VPDF --> VPDS3 --> VPDST --> VPDL
    TOK --> SPF --> SPS3 --> SPST --> SPL
    TOK --> SPDF --> SPDS3 --> SPDST --> SPDL

    VPL -. "asset_sensor fires the detail job" .-> VPDF
    SPL -. "asset_sensor fires the detail job" .-> SPDF
```

The dotted edges are sensor triggers, not asset dependencies. Dagster records no edge between a list load and its detail files asset; the ordering comes from `definitions._build_detail_sensor`, which watches the `load_{list_dataset}_to_snowflake` asset key and launches the detail job on its materialisation.

### Conversations and messages

The customer-service pair follows the same list-then-detail shape as the analytics datasets, on the CX token. The messages chain has no schedule; it is fired by an `asset_sensor` watching that shop's conversations load.

```mermaid
flowchart LR
    TOKCX["access_token_cx"]

    subgraph Extract["Extract"]
        CF["conversations_files"]
        MF["messages_files"]
    end

    subgraph Land["Land"]
        CS3["conversations_in_s3"]
        MS3["messages_in_s3"]
    end

    subgraph Stage["Stage"]
        CST["conversations_snowflake_stage_and_table"]
        MST["messages_snowflake_stage_and_table"]
    end

    subgraph Load["Load"]
        CL["load_conversations_to_snowflake (MERGE on id)"]
        ML["load_messages_to_snowflake (MERGE on id)"]
    end

    TOKCX --> CF --> CS3 --> CST --> CL
    TOKCX --> MF --> MS3 --> MST --> ML

    CL -. "asset_sensor fires the messages job" .-> MF
```

As above, the dotted edge is a sensor trigger and not an asset dependency. `messages_files` reads the conversations table through the `snowflake` resource but deliberately declares no `AssetIn` on it: `.upstream()` would then pull the whole conversations chain into the messages job, and the messages run would rematerialise the asset whose load fires it.

### Fan-out

```mermaid
flowchart LR
    CHAIN["1 dataset chain<br/>access_token to files to in_s3 to stage_and_table to load"]
    CHAIN --> D["x 13 datasets per shop"]
    D --> N["x 30 storefronts<br/>10 regions: de, fr, es, it, us, uk, mx, pl, be, nl<br/>3 brands each"]
    N --> SF[("Snowflake<br/>one TIKTOK_SHOP_REGION_BRAND schema per shop")]
```

### Source to S3 to Snowflake

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant SFR as Snowflake read
    participant API as TikTok Shop Open API
    participant S3 as S3 env-scoped prefix
    participant SF as Snowflake target table

    DG->>SFR: read watermark or item backlog
    SFR-->>DG: newest stored day, or items owed a refresh
    DG->>API: refresh access token
    DG->>API: signed requests, paginated and rate-limited
    API-->>DG: JSON pages
    DG->>S3: clear prefix, then upload every page file
    DG->>SF: CREATE TABLE IF NOT EXISTS, DROP and CREATE STAGE over prefix
    DG->>SF: COPY INTO staging, then MERGE on key, or INSERT OVERWRITE for products
    SF-->>DG: duplicate-key check result
```

The `*_files` assets read Snowflake through the `snowflake` resource before calling the API, which is why the run starts with a read of its own target table. That read is not a Dagster asset edge.

### Incremental refresh

Most datasets read Snowflake first and ask TikTok only for what is missing. Two do not, for different reasons. Products re-fetches the whole catalogue because it is a snapshot, and it is the one dataset loaded by atomic rebuild rather than merge, so each run fully replaces the table. Shop performance re-fetches its endpoint's full 364-day width because one request covers it, so there is no window to size — but it still merges, which is what keeps the history Snowflake holds beyond the API's reach.

| Dataset | What a run fetches |
|---------|--------------------|
| Orders, returns | records updated since the newest `update_time` the table holds, minus `TRANSACTIONAL_OVERLAP_DAYS` (3), against an `update_time_lt` upper bound frozen at walk start |
| Both 202605 funnels | the days absent from the table, never fewer than `PERFORMANCE_LOOKBACK_DAYS` (7), capped at the API's 180-day floor |
| Customer service performance (202407) | the endpoint's full width every run -- `CUSTOMER_SERVICE_HISTORY_DAYS` (87), one request per day because the endpoint takes no granularity parameter, so there is no watermark to derive |
| Shop performance (202609) | the endpoint's full width every run — `SHOP_PERFORMANCE_HISTORY_DAYS` (364) in one request, so there is no window to size |
| Video / SKU **list** (202509) | the days absent from the table, never fewer than `LIST_REFRESH_DAYS` (7), capped at the same floor |
| Video / SKU **detail** (202509) | items whose own detail row is older than their latest list activity plus `DETAIL_ACTIVE_ITEM_DAYS` (3), plus every item never fetched, scanned back over `DETAIL_BACKLOG_HORIZON_DAYS` (179) and capped at `DETAIL_MAX_ITEMS_PER_RUN` (250,000) |
| Video **detail**, additionally | of those, only the videos that cleared the tier gate below |
| Products | everything; it is the only whole-catalogue snapshot |
| Conversations | the whole list every run; it is capped at `CONVERSATION_LIST_ROW_CAP` (1,000) rows rather than dated, so there is no window to size |
| Messages | every conversation whose newest message is not stored yet, walked in full, newest activity first and capped at `MESSAGE_THREADS_MAX_PER_RUN` (5,000) |

The two mechanisms differ in an important way. A **list or funnel window widens** to span whatever gap it finds, so a pipeline missed for a week catches up without intervention:

| Table state | Window downloaded |
|-------------|-------------------|
| Empty or absent (first load) | 180 days, the widest the API serves |
| Current | 7 days |
| Stale by *n* days after failed runs | *n* days, closing the gap automatically |
| Stale by more than 180 days | capped at 180; the rest is permanently unreachable |

**Detail needs no widening**, because staleness is judged per item rather than against a table-wide watermark: an item requalifies once its own detail row falls behind its own latest activity, and anything never fetched qualifies regardless of age. Both 7-day floors exist because TikTok restates recent days as attribution settles, so the newest stored day is not final. Setting `lookback_days` in run config overrides the derived window for a deliberate one-off pull, still capped at 180.

#### The video-detail tier gate

Being owed a call and being worth one are different questions. `video_performance_detail` narrows its backlog once more: a video earns a nightly call only if, across `VIDEO_DETAIL_TIER_WINDOW_DAYS` (2), it sold something or drew more than `VIDEO_DETAIL_TIER_MIN_VIEWS` (100) views. Roughly 12% of active videos clear it; the excluded tier has a median click-through rate of 0.00%, so the requests it would cost buy nothing.

Two things about it are easy to get wrong:

- **The window is anchored on the list table's own newest day, not `CURRENT_DATE()`.** TikTok settles analytics one to two days behind, so a window measured from today is shorter than it reads and empties altogether once the lag exceeds it. `CURRENT_DATE()` would also tie the selection to Snowflake's session timezone (America/Los_Angeles) while the rest of the backlog arithmetic is UTC, so a list load that ran past LA midnight would move the window under the detail run following it.
- **The gate excludes rather than defers.** A rejected item is not at the back of a queue; nothing selects it again until it goes active. That is the point, and it is why a gated run selecting zero items logs a warning naming the day the window was anchored on: the run materialises green either way, and a quiet shop looks exactly like a list pipeline that has stopped delivering.

`sku_performance_detail` deliberately has **no** gate. Its backlog is bounded by catalogue size already (102 items on the largest storefront, from 231 SKUs over 179 days).

#### The conversation row cap

This is the one property of these endpoints nothing in the pipeline can work around, so it is worth knowing before reading the tables.

- **The list is capped at 1,000 rows, not at a date.** A walk of a busy shop always returns exactly 1,000 rows over 51 pages, however many conversations the shop holds.
- **Nothing reaches past it.** The endpoint takes no date parameter. It drops unknown query parameters rather than rejecting them, so a guessed date filter appears to work while returning the same rows; and it ignores `sort_order`, so the far end of the list cannot be reached by reversing it.
- **So the busy shops walk it more often.** On seven storefronts the 1,000 rows cover too little of their own traffic for one walk a day, and how little depends on the hour: `us_ninja_kitchen`'s cap spanned about 3 hours at its busiest. A walk that comes later than the cap reaches back loses conversations for good. An eighth, `es_ninja_kitchen`, repeats as a precaution: its two measured walks (77.7h, then 50.9h) would allow a daily walk, but they fell 35% in a day and a reconstruction from the loaded data put its low at 23h on 6 Oct, so it walks every 12 hours until four weeks show its coverage never under 36h. Those eight, `HIGH_VOLUME_CONVERSATION_SHOPS`, each walk every `CONVERSATION_REPEAT_HOURS_BY_SHOP[shop]` hours, sized so the narrowest coverage seen is at least one and a half repeat periods; at 51 calls a walk, a repeat of N hours costs 51 * 24 / N calls a day for the shop. The other 22 walk once a day.
- **The walk warns on a likely gap.** When a walk returns the full 1,000 rows, every one of them dated, and the oldest row it served, an older duplicate copy included, moved more recently than the newest one already stored, the whole cap was filled by activity since the last walk, so the walk cannot show whether anything else moved in that window; anything that did fell past the cap unseen. It is evidence, not proof: a window that only just filled the cap looks the same and loses nothing. The cap counts rows, and a conversation can fill more than one (see the repeats under API Details), so it is not a count of conversations either. The warning names `HIGH_VOLUME_CONVERSATION_SHOPS` as the remedy if it repeats. A capped walk on its own is not warned about; it is every busy shop every run.
- **The table outlives the cap.** The load merges, so a conversation that falls past the cap keeps its row. History deeper than the cap was never served at the first load and cannot be recovered through this API.

#### The message gate

`messages` walks only the conversations that owe it work: those whose newest message, as the conversation row names it, is not stored yet (`sql/select_conversations_needing_messages.sql`). That one question covers a conversation never walked, one that has moved since, and one whose last walk failed part-way, because of how the walk stores its result:

- **A conversation is stored whole or not at all.** Its messages are kept only when its walk reaches the last page. A walk that fails on page three of five keeps nothing, so its newest message stays unstored and the gate selects it again. Stored newest message therefore means complete conversation.
- **There is no page cap, deliberately.** A capped walk would end cleanly while incomplete, and since the newest message is on the first page the gate could never tell it from a finished one. The deepest conversation walked across all 30 storefronts was 50 pages.
- **A conversation that moves is walked again from the start.** The endpoint has no parameter to fetch only new messages, so a 136-message conversation gaining one message costs 14 calls, not 1. That is the price of a gate that can be trusted.
- **No settling period.** A message never changes once sent, so unlike the video and SKU detail gates there is nothing to wait out.
- **Zero selected is normal**, for a quiet shop or straight after a complete run, and is logged at info rather than warned about. The messages job only runs because that shop's conversation list has just loaded, so an empty answer cannot mean a stalled list.

---

## Snowflake Tables

One schema per shop, named `TIKTOK_SHOP_{REGION}_{BRAND}`. Every table is created as a single `VARIANT` payload column plus `_loaded_at TIMESTAMP_TZ NOT NULL`, and each has its own external stage named `{DATASET}_STAGE` pointing at that dataset's S3 prefix.

| Table | Payload column | Load mode | Key |
|-------|---------------|-----------|-----|
| `ORDERS` | `order_data` | MERGE | `order_data:id` |
| `PRODUCTS` | `product_data` | Atomic rebuild: COPY into `PRODUCTS__STAGING`, then `INSERT OVERWRITE` | `product_data:id` |
| `RETURNS` | `return_data` | MERGE | `return_data:return_id` |
| `SHOP_PERFORMANCE_CX` | `shop_performance_cx_data` | MERGE | `shop_performance_cx_data:date` |
| `CUSTOMER_SERVICE_PERFORMANCE_CX` | `customer_service_performance_cx_data` | MERGE | `customer_service_performance_cx_data:support_date` |
| `CONVERSATIONS_CX` | `conversations_cx_data` | MERGE | `conversations_cx_data:id` |
| `MESSAGES_CX` | `messages_cx_data` | MERGE | `messages_cx_data:id` |
| `PRODUCT_PERFORMANCE_FUNNEL` | `product_performance_funnel_data` | Dated MERGE | `id` + `date` |
| `VIDEO_PERFORMANCE_FUNNEL` | `video_performance_funnel_data` | Dated MERGE | `id` + `date` |
| `VIDEO_PERFORMANCE` | `video_performance_data` | Dated MERGE | `id` + `date` |
| `VIDEO_PERFORMANCE_DETAIL` | `video_performance_detail_data` | MERGE | `video_id` |
| `SKU_PERFORMANCE` | `sku_performance_data` | Dated MERGE | `id` + `date` |
| `SKU_PERFORMANCE_DETAIL` | `sku_performance_detail_data` | MERGE | `sku_id` |

### Load strategy and accuracy guarantees

Two strategies are in use and their guarantees differ.

- **Atomic rebuild** (products only, `sql/atomic_copy_into_table_deduped.sql`). The snapshot is copied into `PRODUCTS__STAGING`, reduced to the freshest row per `id` by `update_time`, and swapped in with one `INSERT OVERWRITE`. The live table is never left empty or partially loaded, and each run fully replaces the prior contents, so source deletions are reflected. Products is the only dataset that can do this, because it is the only download that is still a whole-catalogue snapshot.
- **Merge** (everything else, `sql/merge_into_table.sql` and `sql/merge_dated_into_table.sql`). Both COPY the stage into a temporary `{table}_staging` table with `FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE)` and `ON_ERROR = 'ABORT_STATEMENT'`, reduce it to one row per key with `QUALIFY ROW_NUMBER()`, then MERGE. The key is cast to `STRING` on both sides so two VARIANTs holding the same id under different types still match. Rows the run did not fetch keep their previous values, which is what makes a narrowed, windowed or throttled run safe: it costs freshness on some rows rather than deleting them. It is also what a window requires, since an overwrite would leave the table holding only the window. The trade-off is that a row removed upstream lingers, where a rebuild would have dropped it.
- **The dated merge keys on the pair `(unique_key, date)`.** Keying on the entity alone would collapse every day of a video or product into one row.
- **No duplicate keys.** Nine load assets carry a Dagster asset check counting duplicate keys after the load: `no_duplicate_orders`, `no_duplicate_products`, `no_duplicate_returns`, `no_duplicate_video_details`, `no_duplicate_sku_details`, `no_duplicate_shop_performance_202609_days`, `no_duplicate_customer_service_performance_202407_days`, `no_duplicate_conversations` and `no_duplicate_messages`, across all 30 shops. This is what the merge scripts lean on now that neither carries a full-table repair pass: the merge deduplicates staged rows so it cannot introduce a duplicate, and the check re-reads that invariant afterwards. Neither script collapses rows that were already there, so a historical duplicate survives until something removes it. The dated list loads carry no such check; their key is `(id, date)`.
- **Neither payload carries an `update_time`, and the two are handled differently.** A conversation changes as messages arrive, so the download stamps `update_time` with its newest message's send time in microseconds, from `latest_message.index` (unless the payload ever carries one). Whole seconds would let two snapshots naming messages sent in the same second compare equal. The merge's ordering guard then keeps the newest snapshot, so a slower overlapping run cannot write an older one back and leave the gate comparing against a replaced message. A message never changes, so it gets no stamp and its merge updates unconditionally. Every message carries a `conversation_id` stamped on at download, because the payload does not name its own conversation; it is the only join back to `CONVERSATIONS_CX`.
- **Shop performance's grain is enforced in the download, not by its check.** The load SQL dedupes by the same `date` key the check counts, so on a healthy pipeline the check reads zero by construction — it is a backstop, not a proof. A repeated or multi-day `start_date` fails the download outright, which is the only place that anomaly is visible.
- **Environment isolation.** S3 prefixes are `{env}/tiktok_shop/{region}/{brand}/{dataset}/`, where `{env}` comes from `env_id.path` (`prod`, `stg`, or `dev/<user>`), so a branch deployment or local run can never read, clear or overwrite production objects. Each upload clears the prefix first, so the stage holds only what the current run fetched.

---

## Jobs and Schedules

Every job is `tiktok_shop_{region}_{brand}_{dataset}_job` and selects `{region}_{brand}_load_{dataset}_to_snowflake` plus everything upstream of it. A dataset the CX app serves takes a `_cx` before `_job` and **drops the API version**, so `shop_performance_202609` becomes `..._shop_performance_cx_job` — the job matches the table it writes (`SHOP_PERFORMANCE_CX`) rather than the endpoint it reads, so the two cannot drift apart as endpoints are versioned. Its schedule follows the job's name. Every job carries a `tiktok_shop/shop` run tag, the `domain` tag, and `tiktok_shop/app` set to `cx` or `d2c` — which is what lets the two streams be told apart when routing a failure. Both the suffix and the tag derive from `constants.CX_DATASETS`, so a customer-service endpoint joining that tuple is named and tagged without further change. Schedules use `execution_timezone = "America/New_York"` and take `env_id.default_schedule_status` (RUNNING in STG and PROD, STOPPED in DEV); sensors take `env_id.default_sensor_status`.

| Job (per shop) | Trigger | Slot | Cron |
|----------------|---------|------|------|
| `..._orders_job` | `..._orders_schedule` | regional morning | `constants.REGION_SCHEDULE_CRONS[region]` |
| `..._products_job` | `..._products_schedule` | regional morning | `constants.REGION_SCHEDULE_CRONS[region]` |
| `..._returns_job` | `..._returns_schedule` | regional morning | `constants.REGION_SCHEDULE_CRONS[region]` |
| `..._product_performance_funnel_job` | `..._product_performance_funnel_schedule` | regional morning | `constants.REGION_SCHEDULE_CRONS[region]` |
| `..._video_performance_funnel_job` | `..._video_performance_funnel_schedule` | regional morning | `constants.REGION_SCHEDULE_CRONS[region]` |
| `..._shop_performance_cx_job` | `..._shop_performance_cx_schedule` | regional morning | `constants.REGION_SCHEDULE_CRONS[region]` |
| `..._customer_service_performance_cx_job` | `..._customer_service_performance_cx_schedule` | regional morning | `constants.REGION_SCHEDULE_CRONS[region]` |
| `..._conversations_cx_job` | `..._conversations_cx_schedule` | regional conversation slot, or every one to twelve hours (per shop) on the busy shops | `constants.schedule_cron(shop_label, "conversations")` |
| `..._video_performance_job` | `..._video_performance_schedule` | regional overnight | `constants.ANALYTICS_SCHEDULE_CRONS[region]` |
| `..._sku_performance_job` | `..._sku_performance_schedule` | regional overnight | `constants.ANALYTICS_SCHEDULE_CRONS[region]` |
| `..._video_performance_detail_job` | `..._video_performance_detail_sensor` | none; fires on the shop's `load_video_performance_to_snowflake` materialisation | n/a |
| `..._sku_performance_detail_job` | `..._sku_performance_detail_sensor` | none; fires on the shop's `load_sku_performance_to_snowflake` materialisation | n/a |
| `..._messages_cx_job` | `..._messages_cx_sensor` | none; fires on the shop's `load_conversations_to_snowflake` materialisation | n/a |

The slot times, per region (America/New_York):

| Slot | Datasets | DE | FR | ES | IT | US | UK | MX | PL | BE | NL |
|------|----------|----|----|----|----|----|----|----|----|----|----|
| Overnight (list) | `video_performance`, `sku_performance` | 00:00 | 00:20 | 00:40 | 01:00 | 01:20 | 01:40 | 02:00 | 02:20 | 02:40 | 03:20 |
| Morning | orders, products, returns, both funnels, `shop_performance_202609`, `customer_service_performance_202407` | 03:00 | 03:30 | 04:00 | 04:30 | 05:00 | 06:00 | 07:00 | 07:30 | 08:00 | 08:30 |
| Conversation | `conversations` | 09:10 | 09:50 | 10:10 | 10:50 | 11:10 | 11:50 | 12:10 | 12:50 | 13:10 | 13:50 |

The eight storefronts in `HIGH_VOLUME_CONVERSATION_SHOPS` do not use that slot. They walk every `CONVERSATION_REPEAT_HOURS_BY_SHOP[shop]` hours: seven because their 1,000-row list covers too little of their traffic for one walk a day, and `es_ninja_kitchen` as a precaution (see [The conversation row cap](#the-conversation-row-cap)), and they walk in **UTC**, not New York time: a clock change stretches or skips one gap in a local timezone by an hour, which would use up part of the margin each repeat is sized to leave (an hourly shop's gap would double); in UTC every gap is exactly the repeat. Each region repeats on its own minute, one no other schedule uses.

| Storefront | Walks (UTC) | Narrowest cap coverage seen |
|------------|-------------|-----------------------|
| `us_ninja_kitchen` | :05 every hour | 3.1h |
| `us_shark_home` | :05 past 00, 02, 04 ... 22 | 3.5h |
| `us_shark_beauty` | :05 past 00, 03, 06, 09, 12, 15, 18, 21 | 6.3h |
| `uk_ninja_kitchen` | :35 past 00, 03, 06, 09, 12, 15, 18, 21 | 4.9h |
| `uk_shark_home` | :35 every hour | 2.8h |
| `de_ninja_kitchen` | :25 every hour | 3.6h |
| `de_shark_clean` | :25 past 00, 06, 12, 18 | 19.0h |
| `es_ninja_kitchen` | :15 past 00, 12 | 50.9h |

Each repeat leaves the narrowest coverage seen at least one and a half repeat periods, so traffic half as busy again as the busiest hour measured still loses nothing. A busier day outgrowing it shows up as the conversation walk's likely-gap warning, and a region needs an entry in `CONVERSATION_REPEAT_MINUTES` before one of its storefronts can repeat.

`constants.schedule_cron` takes the shop label, not the region, and raises on anything that is not a storefront in `SHOPS`, so a bare region cannot fall through to the once-daily cron. A once-daily conversation walk fires on minute :10 or :50 and a busy shop's repeat on :05, :25 or :35, none of which any other schedule uses, so no conversation walk shares an instant with another job or another region whatever timezone either runs in. That is a fire-time guarantee, not a promise of no concurrent load: a long run from another slot can still be going. The list walk itself is 51 pages, about a minute and a half.

The 202509 list datasets start at midnight for a full overnight runway. The regional stagger is load-bearing rather than cosmetic: TikTok meters these endpoints against a quota shared by every shop in the app group, so two regions starting together is what exhausts it. An overnight slot may not reuse a morning fire time either, which is why NL takes 03:20 rather than continuing the 20-minute step onto DE's 03:00.

### Triggers and concurrency

The three detail datasets (`video_performance_detail`, `sku_performance_detail`, `messages`) hold no cron at all; `constants.schedule_cron` raises if asked for one, which stops a future caller quietly reinstating the clock. Each detail job is fired instead by its own `dagster.asset_sensor` (`definitions._build_detail_sensor`, one per shop per detail dataset, 90 in all) watching that shop's `load_{list_dataset}_to_snowflake` asset. A detail pipeline picks what to fetch by reading its list table, so keying on the load asset makes the ordering a fact rather than a timing assumption. The previous fixed ten-minute offset could not, and detail read yesterday's list on essentially every run.

Sensors tick every 120 seconds and key their run request on the list load's run id, so a retry or a manual re-run of the list job produces its own detail run rather than collapsing into the first key of the day.

Consequences worth knowing:

- A **failed list run** materialises nothing, so the sensor skips and the detail job does not run. There is no fallback cron, so no run ever reads a list that was never refreshed; the next successful load, retry or scheduled, fires it.
- Detail start times now spread out (list start plus list runtime) instead of landing on one shared cron minute, so the regional stagger is inherited rather than duplicated.
- The overnight slot has to clear the morning one for the two-slot layout to hold, and it does once the lists run incremental: the largest list load is ~1,600 calls (about five minutes), and the largest gated detail run is ~3,700 items at 2.2222s (about two and a quarter hours). Worst case is `uk_ninja_kitchen`, starting 01:40 and finishing near 04:00 against a 06:00 morning slot. The measured 8.7-to-786-minute range predates the incremental lists.
- That margin is the safety net, and it is thin. A list load that reverts to a full sweep, or a detail run that escapes the tier gate, pushes its detail run into the morning slot, where it shares the window with that shop's orders, products, returns and funnel runs against the same credentials and the same shared quota. A list load retried twice fires three detail runs, on distinct run keys, concurrently. **Nothing serialises any of that:** the per-shop `tiktok_shop/shop` tag-concurrency limit is not configured on the deployment, and the rate limiters are per-process, so concurrent runs each target the full rate rather than a share of it. Configuring that limit is what closes it.
- The **messages** sensor is the exception. Its list loads as often as hourly, so it skips a tick while a run of its own job is still in progress (`common.utils.skip_reason_if_job_running`). The skip costs one trigger and no data: Dagster still advances the cursor, so the skipped load is not replayed, and the gate re-reads everything outstanding on the next run. The worst case is one cadence period of delay: that shop's repeat on a busy shop, a day on the rest. The guard is keyed on `messages` by name rather than derived from `CX_DATASETS`, because whether a sensor skips is a scheduling decision, not something a dataset's app implies. The video and SKU sensors deliberately do not skip: their lists load once a night, so their detail runs can only overlap after a list retry, and a run that retry should fire must still fire. The guard is per job, so it still does not order two **different** jobs sharing a shop's credentials.
- The **first tick** of a sensor with no stored cursor (one new to the deployment, or one whose cursor was reset) adopts the current list-load position and skips, rather than firing off a materialisation that is already hours old; with every shop's sensor new at once, that would launch them all in one tick. Existing sensors keep their cursors across deployments, so this rollout adds 30 such ticks, one per new messages sensor. Each costs one list load's trigger: one repeat period on the eight high-volume storefronts, a day on the rest, and for a video or SKU sensor whose cursor is reset, a day. Nothing is lost, since an item never fetched always requalifies and the message gate re-reads everything outstanding.

Every run carries the `tiktok_shop/shop` tag, so a Dagster Cloud tag-concurrency limit of 1 per unique value **could** serialise runs sharing a shop's API credentials. That limit is **not configured on the production deployment today**, so it is an available lever and not a guarantee; nothing in this module may assume it orders anything.

---

## Module Structure

```
sharkninja/tiktok_shop/
|-- __init__.py
|-- _snowflake.py                    # Snowflake client, merge/tier/backlog key types
|-- constants.py                     # Shop registry, schedules, windows, limits, tables
|-- definitions.py                   # Registers assets, jobs, schedules, detail sensors
|-- tiktok_shop.md
|-- assets/
|   |-- __init__.py
|   |-- _analytics_assets.py         # SKU performance list + detail asset chains
|   |-- _analytics_download.py       # SKU list and per-SKU detail download helpers
|   |-- _conversation_download.py    # Conversation list walk and per-conversation message walk
|   |-- _customer_service_assets.py  # CX pipelines: customer service performance, conversations, messages
|   |-- _customer_service_performance_download.py # 202407 customer service day-by-day download
|   |-- _detail_common.py            # Shared per-item detail fetcher and thread pool
|   |-- _id_fetcher.py               # ID-only walks used when no list table exists yet
|   |-- _incremental.py              # Lookback, active-item and message-gate resolution from Snowflake
|   |-- _performance_download.py     # 202605 funnel day-by-day download helpers
|   |-- _daily_window.py             # Lookback validation and output-dir prep
|   |-- _rate_limit.py               # Thread-safe limiters and throttled backoff
|   |-- _shop_performance_download.py # 202609 shop performance download helper
|   |-- _snowflake_ops.py            # Watermarks, backlog queries, load operations
|   |-- _transactional_assets.py     # Orders, products, returns, funnel asset factories
|   |-- _transactional_download.py   # Orders/products/returns paginated downloads
|   |-- _video_assets.py             # Video performance list + detail asset chains
|   |-- _video_detail.py             # Per-video detail download helper
|   |-- main.py                      # build_shop, footprint validation, SHOP_BUILDS
|   |-- utils.py                     # Signing, pagination, retries, S3 upload
|-- sql/
|   |-- atomic_copy_into_table.sql
|   |-- atomic_copy_into_table_deduped.sql
|   |-- copy_into_table.sql
|   |-- create_stage.sql
|   |-- create_table.sql
|   |-- merge_dated_into_table.sql
|   |-- merge_into_table.sql
|   |-- select_conversations_needing_messages.sql
```

---

## API Details

### Authentication and signing

Every run starts with an `access_token` asset, which GETs `https://auth.tiktok-shops.com/api/v2/token/refresh` with `grant_type=refresh_token` and the shop's app key, app secret, and stored refresh token. A response whose `code` is not `0`, or that carries no `data.access_token`, fails the asset.

**Every storefront holds two TikTok app registrations, and registers one token asset per app.** The original app serves the transactional and analytics datasets, reading `TIKTOK_SHOP_{BRAND}_{REGION}_{CREDENTIAL}`; the CX app serves `constants.CX_DATASETS`, reading the same names with a `_CX` suffix. A token is only valid for the app that issued it, so `{shop}_access_token` and `{shop}_access_token_cx` are separate assets and each download depends on the one matching its credentials. A shop builds only the tokens its footprint reaches (both, today), which is the derivation that keeps holding as customer-service endpoints join `CX_DATASETS`.

The two original US shops keep historical names without a region for their first app (`TIKTOK_SHOP_NINJA_KITCHEN_API_KEY`), but their CX names carry the region like everyone else's, because those apps were provisioned after the standard settled.

Each subsequent request is signed with HMAC-SHA256 (`utils.generate_sign`):

1. Sort the query parameters, excluding `access_token` and `sign`, and concatenate them as `keyvalue` pairs with no separators.
2. Prepend the URL path.
3. For a POST, append the exact request body bytes, unless the content type is `multipart/form-data`.
4. Wrap the result in the app secret on both sides, then HMAC-SHA256 it with the app secret as the key and hex-digest it.

The body is serialised **once** with `json.dumps(body).encode("utf-8")` and those same bytes are passed as `data=` rather than `json=`, so the signed content and the wire content cannot diverge through a re-serialisation by `requests`. The access token travels in the `x-tts-access-token` header, never in the sign string. See `generate_sign()` and `_fetch_page()` in `assets/utils.py`.

All requests share one `requests.Session`, so the TCP and TLS handshake is amortised across the thousands of calls a detail run makes.

### Pagination

Paginated walks (`utils._PaginatedDownloader`) follow `data.next_page_token` until it is absent, writing each page to `{file_prefix}_page_{n}.json`. Page sizes: 100 for orders, products, and every analytics list; 50 for returns; 20 for the conversation list, the endpoint's maximum. The conversation list uses this walk and then folds its page files into one `conversations.json`, one row per conversation. Messages do not: `_conversation_download._walk_conversation` pages through one conversation at a time, 10 messages a page (that endpoint's maximum), keeps a conversation only when its walk reaches the last page, and writes every kept conversation's messages to one `messages.json`.

- **Page-size ladder.** On a repeated 500, 502, 503, or 504 the walk steps the page size down through 100, 50, 25, 10 and restores the previous size after three consecutive successful pages.
- **Glitch pages.** TikTok occasionally answers mid-walk with a success payload carrying no items, `total_count=0`, and no `next_page_token`, which would end pagination early. The walk refetches the same page token up to `GLITCH_PAGE_MAX_REFETCHES` (5) times, waiting `2 ** attempt` seconds capped at `GLITCH_PAGE_BACKOFF_CAP_SECONDS` (30). After that the page is accepted and the shortfall is logged. The ID walk feeding the two detail datasets carries the same protection; accepting a glitch page there would truncate the ID list.
- **Drift.** A mismatch between the records written and the API's reported `total_count` is logged as a warning and the result is kept; it never fails the run. Live-shop churn makes exact equality unattainable on long walks, and drift self-heals either way: a rebuilding load replaces the table wholesale, a merging one re-reads its overlap.
- **Item field fallbacks.** Returns look for `return_orders`, then `returns`, then `return_list`; the video ID walk looks for `shop_videos`, then `videos`, then `video_list`; the SKU ID walk looks for `skus`, then `sku_list`, then `sku_performance_list`.

### Rate limiting

Two module-level limiters, because only one endpoint family is throttled.

| Limiter | Minimum spacing | Used by |
|---------|----------------|---------|
| `DETAIL_RATE_LIMITER` | 2.2222 s (about 0.45 req/s) | `utils._signed_get`, the only caller of which is the per-item detail fetcher |
| `BULK_RATE_LIMITER` | 0.2 s (5 req/s) | `utils._fetch_page`, whose callers are the paginated walks (the conversation and message walks included) and `utils.fetch_single`, the single ranged request shop performance uses |

The split needs no request routing; the function boundary already separates the two families. The detail spacing was measured against a quiet shard: 0.5 req/s held at a 7.5% throttle rate while 1.0 req/s hit 100%, a cliff rather than a slope.

Both limiters are thread-safe: a worker claims the next allowed timestamp under a lock, sleeps outside it, and re-checks the cooldown floor before firing, so a backoff another worker applied while it slept is honoured. `apply_backoff` sets an absolute deadline, so several workers reacting to one throttling burst converge on a single cooldown instead of chaining three.

Retry behaviour:

- Retryable TikTok payload codes: `36009002` (rate limit or timeout), `36009007` (upstream failure), `50001` (missing or invalid request id, which arrives with HTTP 403 during transient signing races). Any HTTP 5xx and HTTP 429 are retryable too.
- Throttling is signalled by HTTP 429 or code `36009002`, which confusingly also arrives with HTTP 200 and a non-zero payload code.
- `Retry-After` is honoured when present, with jitter added on top and never subtracted. When the header is absent the wait doubles per attempt, capped at `RATE_LIMIT_BACKOFF_CAP_SECONDS` (60.0), with `RATE_LIMIT_JITTER_FRACTION` (0.25) of the wait randomised. The absence of the header is the signal to back off exponentially; substituting a flat number there is what previously stopped the doubling happening at all.
- Budgets: `API_ERROR_MAX_RETRIES` (5) consecutive API-level failures per page, against the 60-second cap; 10 consecutive transport-level failures (connect or read timeout, where there is no HTTP status) against a 300-second cap. Transport errors get the larger budget because they usually mean a network outage, and failing a walk hundreds of pages deep forces a full re-download. A single per-item detail failure gets `DETAIL_ITEM_MAX_RETRIES` (3), deliberately shorter so one bad item cannot hold up the worker pool.

### Per-endpoint quirks

**Orders and returns (`/202309/.../search`).** What makes the resume gap-free is the frozen `update_time_lt` upper bound pinned at walk start, not the sort order: a record updated mid-walk falls outside the requested window however the pages are ordered, and the next run's window starts at `MAX(update_time)` and so reaches back past it. `TRANSACTIONAL_OVERLAP_DAYS` absorbs the residual risk of a row leaving the result set mid-walk and nudging another past the cursor, plus the API's documented tolerance around the requested range. One overlap serves both, because the orders walk is the longer of the two by a wide margin. The orders search honours `sort_field=update_time&sort_order=ASC`; the returns search does not, answering with several internally-sorted sub-runs concatenated. Both requests set it anyway, since ascending order still helps a mid-walk update land ahead of the cursor rather than behind it.

**Products (`/product/202309/products/search`).** The only whole-catalogue snapshot, requested with `category_version=v2` and no window.

**Performance funnels (`/analytics/202605/...`).** Both report a window's totals with no per-record date and accept no granularity parameter, so a single ranged call cannot produce a dated series. Each day is fetched separately and `utils.inject_date_into_page_files` stamps the day onto every record before upload. `end_date_lt` is exclusive and today is never fetched because it is still accumulating. No volume is lost this way: the counting metrics sum across the daily calls to exactly what one ranged call returns, because TikTok does not deduplicate across days. Both are requested with `currency=USD`; several money fields document that they ignore that and report local currency anyway, but every amount carries its own currency code. The video funnel requests `account_type=ALL` so affiliate and marketing videos are included; the product funnel requests `product_status_filter=ALL` so a product that goes inactive mid-window keeps reporting the days it was selling.

Both endpoints floor `start_date_ge` at roughly today minus 180 days, and the floor cannot be worked around by requesting smaller chunks. Anything older is permanently unreachable, so these datasets merge a rolling window rather than rebuilding: Snowflake is the system of record beyond 180 days.

> **These rows are a daily-grain series, not summable period totals.** Rates and averages such as `click_through_rate`, AOV and `avg_customers` are per-day figures that must be recomputed from their components, not summed. The `unique_*` counts are unique within a day only, so summing them overstates distinct users across a period.

> **Version history.** This dataset was built against `202509` and moved to `202609` before merge. The two return identical values -- GMV, orders and items matched exactly across three shops and eight days, on the same dates -- and share the same date floor, so the move was a widening rather than a correction. `202609` adds product impressions and clicks, average order value, cancellations and returns, tax and shipping, and GMV attributed by source (video, live, product card, shop tab and search). It drops `gross_revenue`, and flattens `sales.gmv.overall.amount` to `sales.gmv.amount` -- the latter matters to anyone writing dbt models against this table.

**Shop performance (`/analytics/202609/shop/performance`).** Unlike the funnels, this one answers a whole window in **one request**. With `granularity=1D` it returns one interval per day, each carrying its own `start_date` and `end_date`, in ascending order. It is not paginated, so it goes through `utils.fetch_single` rather than the `download_paginated_data` walk. Verified against the live API at 1, 7, 30, 90, 180 and 364 days: the interval count matched the requested day count exactly every time, with no cap and no silent truncation.

The response is split into one record per day, each keeping the shape a single-day response would have had — `date`, `latest_available_date`, and a `performance.intervals` array holding that one day — so a row is identical however the window was fetched. That `date` is the table's unique key. Only the response's `data` body is stored; the transport envelope is dropped, because `request_id` changes on every call and would make otherwise identical rows differ between runs.

No `currency` parameter is sent. The 202609 query-parameter list documents none and every amount carries its own currency code, so each shop reports in its own currency with no conversion logic. The retired 202405 helper hardcoded `currency=USD` and so reported non-US shops' GMV in dollars; **any historical revenue figure from the old `SHOP_PERFORMANCE` table is USD regardless of market.**

Four endpoint behaviours worth knowing:

- **A shop with less history than the window is clamped server-side.** A 364-day request against a storefront trading for 59 days returns 59 intervals and `code=0`, not an error. Asking day by day instead returns a zero-filled interval for every pre-trading day, so this dataset reports only the days a shop actually has. Row counts therefore differ per shop.
- **A window starting before the floor is rejected outright**, not clamped, with code `28001022`, so the lookback is validated before the request is built. The boundary is rolling and moves by a day: `today - 364` worked and `today - 365` was rejected on 2026-09-07, while `today - 365` worked and `today - 366` was rejected on 2026-09-29. `SHOP_PERFORMANCE_HISTORY_DAYS` sits one day inside it deliberately. The floor is measured in the *shop's* timezone while the window is computed in UTC, so the two can disagree by a day around midnight for a shop east of UTC. The download drops the oldest day and retries once rather than modelling every storefront's timezone; measured across all storefronts none has triggered this, so the retry is defensive and unexercised.
- **Some markets have permanent gaps in the middle of the series.** Measured 2026-09-07: MX was missing 67 days (including `2026-03-23` to `2026-05-25`), FR 1–5 days, `it_ninja_kitchen` one. The dates are identical for every shop in a market, so these are upstream backfill holes rather than shop behaviour — and since the endpoint returns zero-GMV days happily, an absent date means absent data rather than a quiet day. A gap is logged and counted in `missing_days` metadata, never treated as an error: the load merges, so the days that were served are refreshed and the rest keep the rows they already hold.
- **A head that stops advancing is the one failure this dataset can have while reporting success.** `missing_days` counts interior holes only, and the merge cannot self-heal a stale head the way it absorbs an interior gap — days that stop arriving simply keep the rows they already have, so the table looks current while standing still. The newest day served is therefore compared against the endpoint's own `latest_available_date` and the difference emitted as `days_behind_latest_available`, with a warning when it is non-zero. The response already carried that field; nothing read it before. It is a warning rather than a failure because the endpoint is legitimately a day behind on yesterday for some markets.

An empty response fails the asset. The merge would leave existing rows untouched, so an empty download would otherwise be invisible: nothing staged, nothing merged, and a green run that changed nothing.

The table is `SHOP_PERFORMANCE_CX`, and what is *absent* from that name matters as much as what is in it.

It is **not** `SHOP_PERFORMANCE`: the older table holds 202405-shaped payloads (flat, e.g. `intervals[].gmv`) while 202609 nests everything under `sales`, `traffic` and `breakdowns`, so writing the new shape into the old table would silently break every reader.

It carries **no API version**. An earlier revision used `SHOP_PERFORMANCE_202609`, with the version there purely to avoid that collision — but `_CX` already avoids it, so the version was naming the table twice for one reason. Leaving it out also means the next endpoint version can be ingested into the same table instead of forcing a new one and a migration of every dbt model reading it. **The version belongs to the request, not to the data**, and it is still visible where it is useful: the dataset key, the asset names and the S3 prefix all keep `202609`, so the payload shape on disk is never ambiguous. Job and schedule names do **not** — they follow the table, for the same reason the table drops it; see the naming rule above. The VARIANT column does not — it follows the table, as the next paragraph explains.

The `_CX` marks the workstream that owns it, matching the `_cx` on its job and schedule. It is applied by `constants._table_stem`, derived from `CX_DATASETS`, so every customer-service endpoint inherits it.

The VARIANT column follows the table rather than the dataset key — `SHOP_PERFORMANCE_CX` holds `shop_performance_cx_data` — so the two can never disagree about the version. `constants.payload_column` derives it. The older datasets keep hand-written column names that predate the rule and are singular where the table is plural (`ORDERS` holds `order_data`), so they are left alone. The S3 prefix and local directory still carry the dataset's own name, version included: those are internal to ingestion, and the version is what identifies the payload shape sitting in the bucket.

### Customer service performance (`/customer_service/202407/performance`)

**One request per day, not one per window.** The endpoint takes no `granularity` parameter, so a wider range returns a single aggregate — counts summed, rates averaged — and the daily numbers are then unrecoverable. Measured on one shop: 1 day gave 38 sessions, 7 days 367, 30 days 1,310, always one flat object. The download therefore walks the window a day at a time, 87 requests per shop per night.

**The payload carries no date.** It returns the metrics and nothing identifying the day they belong to, so the requested day is stamped onto each record and becomes the merge key. That stamp is sound rather than assumed: seven single-day requests summed to exactly the session count of one seven-day request, so the days tile the range with no gap or overlap. The same problem and the same fix apply to the analytics list endpoints, via `utils.inject_date_into_page_files`.

**A day with no activity omits `performance` entirely** rather than returning zeros — a storefront that had not launched yet answers `code=0` with nothing in it. Those days are counted in `days_absent` metadata and not stored, so row counts vary with a shop's age exactly as they do for shop performance. A day outside the rolling history floor raises `45101001` and is counted separately in `days_skipped`, because a moving floor is worth noticing while a quiet day is not. Every other API error fails the run.

**The metric set varies by shop.** `satisfaction_percentage` was absent on five of twelve shops sampled, because its denominator is rated sessions only. Records are stored exactly as they arrive and a missing metric is never defaulted, so a reader can tell "no data" from "zero".

**History is a rolling window of roughly 88 days**, far shorter than shop performance's 364. `CUSTOMER_SERVICE_HISTORY_DAYS` sits one day inside it. Every run sweeps the whole width rather than a recent slice: the metrics settle at different speeds — session counts immediately, response figures within about a day, `cs_guided_gmv` and `conversion_rate` only after the seven-day order attribution closes, and `satisfaction_percentage` never fully, since late ratings keep moving it. A day fetched once is not final. Sweeping the width also means the first run needs no separate backfill and a missed night repairs itself.

**Provisional-ness is a read-time property, not a stored one.** A row written today as provisional is final in a week, so any flag belongs in dbt (`datediff('day', support_date, current_date) < 7`) rather than in the table.

That seven-day rule covers the metrics that settle — session counts, response figures, `cs_guided_gmv` and `conversion_rate`, all of which are final once the order-attribution window closes. It does **not** cover `satisfaction_percentage`, which never fully settles because late ratings keep moving it; treat that column as provisional at any age. A single row-level flag would otherwise tell a reader that a 30-day-old satisfaction figure is final when it is not.

### Customer service conversations and messages (`/customer_service/202309/conversations`)

**The list is row-capped, not dated.** See [The conversation row cap](#the-conversation-row-cap): at most 1,000 rows, no date parameter, unknown parameters dropped rather than rejected, `sort_order` ignored. The whole list is walked on every run.

**An empty page mid-walk is structural.** Every capped shop returns a page with no rows and a `next_page_token` still pointing further, on every walk. The walk ends only on an empty token, never on an empty page; ending on the empty page truncates the list at that point.

**The list repeats a conversation that moves mid-walk**, about one row in a thousand. The download keeps the copy carrying the newest message, so the merge receives one row per conversation.

**Messages pages are capped at 10, the list at 20.** One more is rejected with `36009004`. `sort_order` is honoured on messages, but none is sent: the walk is all-or-nothing, so order does not matter, and asking for one would invite reading page one as special.

**A message carries no conversation id.** It is stamped onto every message at download as `conversation_id`.

**When a messages run skips a conversation, and when it fails.**

- A conversation the endpoint cannot serve answers HTTP 500 with `36009003`, not a not-found code. It is retried like any 5xx.
- After its retries it is left behind and selected again next run. One such conversation never fails a run on its own.
- A code in `MESSAGE_SKIPPABLE_CODES` rejects one conversation (seen: `45101001 'param err'`, HTTP 200). It is skipped the same way.
- Any other non-retryable error, such as a rejected token or signature, fails the run at once, as in the other detail runs.
- A run that walked nothing fails when more conversations failed than `DETAIL_MAX_MISSING_RATIO` (0.10, floor 2) allows.
- It also fails when it walked nothing and stopped on the throttling streak below. Both point at the API, its quota or the credentials.
- Past that budget, a run that has walked something stops early and keeps what it walked.
- It also stops once `DETAIL_MAX_CONSECUTIVE_THROTTLES` (10) conversations in a row are abandoned to throttling: the quota is spent.
- A conversation throttled during its retries counts, even when its last response was a 5xx. A completed walk restarts the count.

**First load.** A storefront's first messages run walks every conversation in its list, up to 1,000; on a capped shop that took 6 to 14 minutes in the branch-deployment runs of all 30 storefronts. If it stops part-way, nothing needs doing: the next run selects exactly what was left, since a conversation only counts as stored once its walk completed. A brand-new messages sensor adopts its position on its first tick, so the first conversations load after deployment does not fire it; the second does.

**Quiet storefronts land small tables, correctly.** `pl_shark_beauty` and `pl_shark_clean` have a year of sales and little support activity, and `be_shark_beauty` and `be_shark_home` are weeks old: their first loads held 10, 50, 3 and 9 conversations. A near-empty, or even empty, `CONVERSATIONS_CX` or `MESSAGES_CX` for those four is the right answer, not a fault.

**Analytics list endpoints (`/analytics/202509/...` without an item id).** Fetched one day at a time against the same rolling floor of roughly today minus `PERFORMANCE_MAX_HISTORY_DAYS` (180); older days return code `28001022` and are skipped per day rather than failing the run, so a young shop still yields the days it has.

**Analytics detail endpoints (`/analytics/202509/shop_{videos,skus}/{id}/performance`).** One call per item, each returning every daily interval for that item across a 179-day window. TikTok caps the per-call window near 180 days, and this one is never narrowed: the load merges on the item id and one row carries the whole window, so a shorter window would replace an item's full record with less of it. Only the set of items is narrowed; see [Incremental refresh](#incremental-refresh).

- When a shop has no list table yet, the video chain falls back to `_id_fetcher.fetch_video_ids`, an ID-only walk of the list endpoint capped by `cap_discovered_ids`.
- Skippable per-item codes are `28001007` (item not found) and `28001022` (date outside the API's range); both are expected and are not counted as failures. Individual drop-outs are normal: a brand-new item can fall outside the API's date range, and one item can exhaust its timeout retries.
- Past `DETAIL_MAX_MISSING_RATIO` (0.10) of genuine failures, with a floor of `DETAIL_MIN_FAILURE_BUDGET` (2), or `DETAIL_MAX_CONSECUTIVE_THROTTLES` (10) throttled items in a row, the API is treated as degraded: the run stops early and **keeps what it fetched**. Every further item would cost a full retry budget against the shared quota, and the items it did not reach are still selected next run. Only a run that retrieves nothing at all fails, which points at the API or the credentials rather than at busyness.
- Fan-out is 5 concurrent workers for SKU detail and 2 for video detail, all sharing `DETAIL_RATE_LIMITER`, so total throughput against the throttled endpoint stays bounded either way. Items are submitted to the pool 2,000 at a time.
