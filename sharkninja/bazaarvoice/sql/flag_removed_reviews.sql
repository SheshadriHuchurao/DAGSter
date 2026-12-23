-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:removed_table_name: DUMMY_REMOVED

-- The flag keeps _loaded_at, so dbt never prefers a flagged copy of a review.
UPDATE {table_name} AS target
SET removed_at = CURRENT_TIMESTAMP()
FROM {removed_table_name} AS removed
WHERE
    target.review_id = removed.review_id
    AND target.product_id = removed.product_id
    AND target.reference_sku = removed.reference_sku
    AND target._loaded_at = removed.target_loaded_at
    AND target.removed_at IS NULL;
