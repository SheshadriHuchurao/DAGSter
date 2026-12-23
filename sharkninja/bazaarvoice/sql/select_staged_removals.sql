-- sqlfluff:templater:python:context:removed_table_name: DUMMY_REMOVED

-- Reads this session's list. A SKU in another case than the catalog is a
-- stale copy. The API ignores case, so the run does not ask about it.
SELECT
    review_id,
    product_id,
    reference_sku
FROM {removed_table_name}
-- An absent product has no catalog spelling, so the run asks about all.
WHERE page_key IS NULL OR reference_sku = page_key;
