-- Run at the head of every chain, so it must stay idempotent.
-- The schema itself is created by BaseClient.create_and_set_schema(), the
-- common-module helper AGENTS.md names as the canonical path - duplicating its
-- CREATE SCHEMA here would also have skipped its USE SCHEMA half.

CREATE FILE FORMAT IF NOT EXISTS {file_format}
TYPE = 'JSON'
STRIP_OUTER_ARRAY = TRUE;

CREATE TABLE IF NOT EXISTS {categories_table} (
    site_id STRING,
    category_id STRING,
    category_name STRING,
    original_name STRING,
    -- The category tree, its own column for the same reason the listings table
    -- gives period one: a nested array of variable depth that callers query
    -- directly, rather than something only reachable through json_data.
    path_from_root VARIANT,
    json_data VARIANT,
    _retrieved_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL
);

CREATE TABLE IF NOT EXISTS {sales_listings_table} (
    -- Key columns, set from the request rather than the payload, so a MERGE
    -- can key on them without reaching into json_data.
    site_id STRING,
    category_id STRING,
    report_month DATE,
    listing_id STRING,
    -- The documented DTO, typed as the vendor declares it. Every `double?`
    -- lands as FLOAT: the sample payload carries values like
    -- 10.917480037361383, so any fixed scale would silently truncate.
    site STRING,
    listing_title STRING,
    listing_code STRING,
    catalog_product_id STRING,
    sku STRING,
    gtin STRING,
    model STRING,
    brand STRING,
    item_condition STRING,
    listing_type STRING,
    listing_picture STRING,
    listing_link STRING,
    deal_status STRING,
    is_on_sale STRING,
    international_purchase STRING,
    currency STRING,
    original_price_local_currency FLOAT,
    accepts_mercado_pago BOOLEAN,
    offers_free_shipping BOOLEAN,
    offers_mercado_envios BOOLEAN,
    -- Absent from the vendor's 19/Apr/22 DTO, present live. Strings, not
    -- booleans: the values are 'Si' and 'No', so they are stored as sent
    -- rather than guessed into a BOOLEAN.
    offers_flex STRING,
    offers_full STRING,
    seller_id STRING,
    seller_name STRING,
    seller_nickname STRING,
    seller_type STRING,
    seller_category STRING,
    seller_state STRING,
    seller_city STRING,
    non_professional_seller FLOAT,
    professional_seller FLOAT,
    official_store_id STRING,
    official_store_name STRING,
    category_level_1 STRING,
    category_level_2 STRING,
    category_level_3 STRING,
    category_level_4 STRING,
    category_level_5 STRING,
    category_level_6 STRING,
    category_level_7 STRING,
    level_1_id STRING,
    level_2_id STRING,
    level_3_id STRING,
    level_4_id STRING,
    level_5_id STRING,
    level_6_id STRING,
    level_7_id STRING,
    category_path STRING,
    complete_category STRING,
    -- The nested daily array, left as VARIANT. Flattening it to one row per
    -- day is a downstream dbt concern.
    period VARIANT,
    -- The whole untouched listing. Kept because the vendor's doc is dated
    -- 19/Apr/22 and the API serves only the current and previous calendar
    -- month, so a field the typed columns above miss cannot be backfilled
    -- once those two months pass.
    json_data VARIANT,
    _retrieved_at TIMESTAMP_TZ,
    -- Position of the row within ITS CATEGORY, from 0. Only the MERGE uses
    -- it, as the tiebreak when the vendor sends one listing twice in a
    -- category-month; _retrieved_at cannot serve, being one value per run.
    -- Per category rather than global because categories are fetched
    -- concurrently, so a global counter could not be deterministic.
    _source_row NUMBER,
    _loaded_at TIMESTAMP_TZ NOT NULL
);

COMMENT ON TABLE {categories_table} IS
'Nubimetrics category entitlements, from GET /corporateapi/api/v1/Categories.
Grain: one row per (site_id, category_id) per run, keyed with _retrieved_at.
Append-only, so the history shows when a market gained or lost access to a
category. Take the latest _retrieved_at per site_id for the current list.
Loaded by the Dagster assets nubimetrics_<site>_categories_snowflake.';

COMMENT ON COLUMN {categories_table}.site_id IS
'Mercado Libre site code: MLA Argentina, MLB Brazil, MLC Chile, MCO Colombia,
MLM Mexico. Set from the request, not the payload.';
COMMENT ON COLUMN {categories_table}.category_id IS
'Mercado Libre category id, the value passed as CategoryId to the
Sales-Listings endpoint.';
COMMENT ON COLUMN {categories_table}.category_name IS
'Category name as it stood at the time of the run.';
COMMENT ON COLUMN {categories_table}.original_name IS
'The vendor''s originalName field, sent alongside categoryName. Identical to
category_name in every row observed so far, but they are separate fields on
their side: a rename in either place would make them diverge, so both are
stored rather than assuming one stands for the other.';
COMMENT ON COLUMN {categories_table}.path_from_root IS
'Array of the ancestor categories from the Mercado Libre root down to this
one, each with id, name and originalName. Variable depth, 1 to 7 levels, which
is why it stays a VARIANT rather than becoming fixed columns. The vendor
documents it as informative only; the listings table carries the same tree as
typed category_level_1..7 / level_1_id..7_id per listing.';
COMMENT ON COLUMN {categories_table}.json_data IS
'Raw unmodified API payload for the category. Retained whole even though every
field it holds now has its own column, so a field the vendor adds later is not
lost before anyone notices it exists.';
COMMENT ON COLUMN {categories_table}._retrieved_at IS
'When Nubimetrics was called. One value shared by every row in a run, so it
also distinguishes runs in this append-only table.';
COMMENT ON COLUMN {categories_table}._loaded_at IS
'When this row was written to Snowflake. Use _retrieved_at for data
freshness, this for pipeline activity.';

COMMENT ON TABLE {sales_listings_table} IS
'Nubimetrics Mercado Libre listing sales, from GET
/corporateapi/api/v1/ItemsReport/Sales-Listings. Grain: one row per
(site_id, category_id, report_month, listing_id), which is also the MERGE key,
so re-running a month replaces its rows rather than duplicating them. Daily
figures are nested in the period array, not spread across rows - flatten it
downstream for daily grain. The vendor serves only the current and previous
calendar month, so there is no history before the pipeline started. Loaded by
the Dagster assets nubimetrics_<site>_sales_listings_snowflake.';

COMMENT ON COLUMN {sales_listings_table}.site_id IS
'Mercado Libre site code, set from the request. Prefer this over the site
column, which comes from the payload and carries the same value.';
COMMENT ON COLUMN {sales_listings_table}.category_id IS
'The CategoryId requested, set from the request. This is the purchased parent
category; the category_level_* columns hold where the listing actually sits,
which is usually deeper.';
COMMENT ON COLUMN {sales_listings_table}.report_month IS
'First day of the month the figures cover. The endpoint ignores the day
component of its Date parameter and always aggregates by month, so every
request is normalized to day one and this is never mid-month.';
COMMENT ON COLUMN {sales_listings_table}.listing_id IS
'The payload id field, which the vendor documents as the Listing ID and the
key to join on. Do not join on listing_title - many listings share one.';
COMMENT ON COLUMN {sales_listings_table}.seller_id IS
'A HASHED third-party seller id from the payload. This is the competitor
selling the listing, NOT the SharkNinja SellerId used to authenticate the
request, which is not stored per row.';
COMMENT ON COLUMN {sales_listings_table}.seller_nickname IS
'Marketplace nickname of the third-party seller. Unlike seller_id this is not
hashed, so for a small trader it can identify a natural person.';
COMMENT ON COLUMN {sales_listings_table}.non_professional_seller IS
'Vendor sends this as a double, 0.0 or 1.0, not a boolean. Typed as FLOAT to
match. professional_seller is its complement.';
COMMENT ON COLUMN {sales_listings_table}.accepts_mercado_pago IS
'The payload key is acceptsMercadopago, with a lowercase p, though the
vendor DTO declares AcceptsMercadoPago. Both spellings are read on load.';
COMMENT ON COLUMN {sales_listings_table}.offers_flex IS
'Whether the listing offers Mercado Libre Flex, their same-day local delivery
programme. Sent as the strings Si or No, not a boolean, so stored as sent.
Undocumented: absent from the vendor DTO dated 19/Apr/22, found live.';
COMMENT ON COLUMN {sales_listings_table}.offers_full IS
'Whether the listing uses Mercado Libre Full, their fulfilment programme.
Sent as the strings Si or No, not a boolean, so stored as sent. Undocumented:
absent from the vendor DTO dated 19/Apr/22, found live.';
COMMENT ON COLUMN {sales_listings_table}.period IS
'Days in report_month with sales, each carrying salesUnits, sales and
finalPrice in local currency and USD, cancellations, and exchangeRateUsd.
Days with no sales are absent. Flatten for daily grain.

Cancellations fall on the day the cancellation took effect, not the original
sale day, so net sales cannot be salesUnits - cancellationsUnits for a single
day - net out over a period. The open month''s earlier days can still be
revised, which is why it is re-fetched daily; a closed month is final.';
COMMENT ON COLUMN {sales_listings_table}.json_data IS
'The raw unmodified listing payload, period included. Kept as the audit
trail: the typed columns follow a doc dated 19/Apr/22, and because the API
serves only two months of data, a field missed there cannot be recovered
later.';
COMMENT ON COLUMN {sales_listings_table}._retrieved_at IS
'When Nubimetrics was called for this data. One value shared by every row in
a run. Refreshed whenever the MERGE updates the row. Use this to judge how
fresh the figures are, since an open month is re-fetched daily.';
COMMENT ON COLUMN {sales_listings_table}._source_row IS
'Position of this row within ITS CATEGORY, ascending from 0. Per category, not
per market-month: categories are fetched concurrently, so a global counter
could not be deterministic. Every category in a month therefore has its own
sequence starting at 0, and the column cannot be used to order or diff rows
across a market-month. Present only so the MERGE has a deterministic tiebreak
when the vendor returns one listing twice within a category-month, where the
later occurrence wins. Not meaningful for analysis.';
COMMENT ON COLUMN {sales_listings_table}._loaded_at IS
'When this row was last written to Snowflake. Reset by every MERGE, so a
re-run overwrites it and the earlier attempt is no longer visible here - the
S3 history still has it.';
