-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE

-- This counts rows, not distinct reviews. A stale copy of a review on a page
-- makes a mismatch. Then the check flags the stale copy.
SELECT
    UPPER(reference_sku) AS page_id,
    COUNT(*) AS review_count
FROM {table_name}
WHERE removed_at IS NULL
GROUP BY page_id;
