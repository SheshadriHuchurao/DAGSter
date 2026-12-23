-- sqlfluff:templater:python:context:schema_name: DUMMY_SCHEMA
-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:landing_table_name: DUMMY_LANDING

CREATE SCHEMA IF NOT EXISTS {schema_name};

-- Grain is (review_id, product_id, reference_sku): a syndicated review is
-- shown against several products, and the product it was fetched for is not
-- necessarily the one it names.
CREATE TABLE IF NOT EXISTS {table_name} (
    review_id VARCHAR NOT NULL,
    product_id VARCHAR NOT NULL,
    reference_sku VARCHAR NOT NULL,
    content_locale VARCHAR,
    is_syndicated BOOLEAN,
    last_modification_time TIMESTAMP_TZ,
    review VARIANT,
    _loaded_at TIMESTAMP_TZ NOT NULL
);

-- TRANSIENT: the landing table sits at zero rows between runs, so Fail-safe
-- storage would only bill for rows the same run deletes minutes later.
--
-- _run_id scopes every batch to the run that copied it, so two partitions of
-- one region running concurrently (a backfill, or a manual run overlapping the
-- schedule) cannot merge or delete each other's rows.
CREATE TRANSIENT TABLE IF NOT EXISTS {landing_table_name} (
    review VARIANT,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _run_id VARCHAR NOT NULL
);
