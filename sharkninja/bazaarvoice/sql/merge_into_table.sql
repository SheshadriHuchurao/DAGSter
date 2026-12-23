-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:landing_table_name: DUMMY_LANDING
-- sqlfluff:templater:python:context:run_id: dummy-run-id

MERGE INTO {table_name} AS target
USING (
    SELECT
        review_id,
        product_id,
        reference_sku,
        content_locale,
        is_syndicated,
        last_modification_time,
        review
    FROM (
        SELECT
            review:Id::VARCHAR AS review_id,
            review:ProductId::VARCHAR AS product_id,
            review:_ReferenceProductId::VARCHAR AS reference_sku,
            review:ContentLocale::VARCHAR AS content_locale,
            review:IsSyndicated::BOOLEAN AS is_syndicated,
            TRY_TO_TIMESTAMP_TZ(
                review:LastModificationTime::VARCHAR
            ) AS last_modification_time,
            review
        FROM {landing_table_name}
        WHERE
            -- Only this run's batch, so a concurrent partition of the same
            -- region cannot have its rows merged by the wrong run.
            _run_id = '{run_id}'
            AND review:Id::VARCHAR IS NOT NULL
            -- product_id and reference_sku are part of the match key, and NULL
            -- never matches, so a null would insert a fresh duplicate on every
            -- run.
            AND review:ProductId::VARCHAR IS NOT NULL
            AND review:_ReferenceProductId::VARCHAR IS NOT NULL
    )
    -- The grain is one row per review per product per reference sku. A
    -- syndicated review is shown against several products and is a distinct
    -- row for each; the product's own fetch also returns its family, so the
    -- same triple repeats within a run and MERGE aborts if that is not
    -- collapsed here.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY review_id, product_id, reference_sku
        ORDER BY last_modification_time DESC NULLS LAST
    ) = 1
) AS source
    ON
        target.review_id = source.review_id
        AND target.product_id = source.product_id
        AND target.reference_sku = source.reference_sku
-- Guards against an older partition rerunning after a newer one and replacing
-- a review with a stale payload. A NULL target timestamp is accepted
-- explicitly, since comparing against NULL is unknown rather than true and
-- such a row could otherwise never be updated again.
WHEN MATCHED AND (
    target.last_modification_time IS NULL
    OR source.last_modification_time > target.last_modification_time
) THEN
    UPDATE SET
        target.content_locale = source.content_locale,
        target.is_syndicated = source.is_syndicated,
        target.last_modification_time = source.last_modification_time,
        target.review = source.review,
        target.removed_at = NULL,
        target._loaded_at = CURRENT_TIMESTAMP()
-- A fetched row is on its page again. The payload is not newer, so only the
-- flag changes.
WHEN MATCHED AND target.removed_at IS NOT NULL THEN
    UPDATE SET
        target.removed_at = NULL,
        target._loaded_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    review_id,
    product_id,
    reference_sku,
    content_locale,
    is_syndicated,
    last_modification_time,
    review,
    _loaded_at
) VALUES (
    source.review_id,
    source.product_id,
    source.reference_sku,
    source.content_locale,
    source.is_syndicated,
    source.last_modification_time,
    source.review,
    CURRENT_TIMESTAMP()
);
