-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:landing_table_name: DUMMY_LANDING
-- sqlfluff:templater:python:context:removed_table_name: DUMMY_REMOVED
-- sqlfluff:templater:python:context:run_id: dummy-run-id
-- sqlfluff:templater:python:context:checked_before: 2024-01-01

-- TEMPORARY: the list belongs to this session only, so concurrent runs never
-- share it. The run counts the list before it flags any row.
CREATE TEMPORARY TABLE IF NOT EXISTS {removed_table_name} (
    review_id VARCHAR NOT NULL,
    product_id VARCHAR NOT NULL,
    reference_sku VARCHAR NOT NULL,
    -- The page id as the catalog spells it. NULL for an absent product.
    page_key VARCHAR,
    -- The flag skips a row that another run loaded again after this list.
    target_loaded_at TIMESTAMP_TZ NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL
);

-- Each call starts a new list, also when a session runs the check twice.
TRUNCATE TABLE {removed_table_name};

INSERT INTO {removed_table_name} (
    review_id,
    product_id,
    reference_sku,
    page_key,
    target_loaded_at,
    _loaded_at
)
WITH checked_pages AS (
    -- One marker row names each page that this run pulled in full. One
    -- row per page, so a second spelling cannot list a target row twice.
    SELECT
        UPPER(review:_ReconciledProductId::VARCHAR) AS page_id,
        MAX(
            IFF(
                review:_AbsentFromCatalog::BOOLEAN,
                NULL,
                review:_ReconciledProductId::VARCHAR
            )
        ) AS page_key
    FROM {landing_table_name}
    WHERE
        _run_id = '{run_id}'
        AND review:_ReconciledProductId::VARCHAR IS NOT NULL
    GROUP BY page_id
),

fetched AS (
    SELECT DISTINCT
        review:Id::VARCHAR AS review_id,
        review:ProductId::VARCHAR AS product_id,
        review:_ReferenceProductId::VARCHAR AS reference_sku
    FROM {landing_table_name}
    WHERE
        _run_id = '{run_id}'
        -- The same filters as the MERGE source.
        AND review:Id::VARCHAR IS NOT NULL
        AND review:ProductId::VARCHAR IS NOT NULL
        AND review:_ReferenceProductId::VARCHAR IS NOT NULL
)

SELECT
    target.review_id,
    target.product_id,
    target.reference_sku,
    checked_pages.page_key,
    target._loaded_at AS target_loaded_at,
    CURRENT_TIMESTAMP()::TIMESTAMP_TZ AS _loaded_at
FROM {table_name} AS target
INNER JOIN checked_pages
    ON UPPER(target.reference_sku) = checked_pages.page_id
LEFT JOIN fetched
    ON
        target.review_id = fetched.review_id
        AND target.product_id = fetched.product_id
        AND target.reference_sku = fetched.reference_sku
WHERE
    fetched.review_id IS NULL
    AND target.removed_at IS NULL
    -- A row that another run loaded after this pull began is not judged here.
    AND target._loaded_at < '{checked_before}'::TIMESTAMP_TZ;

SELECT COUNT(*) AS removed_count FROM {removed_table_name};
