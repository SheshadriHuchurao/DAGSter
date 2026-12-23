-- sqlfluff:templater:python:context:removed_table_name: DUMMY_REMOVED
-- sqlfluff:templater:python:context:values: ('1', 'P1', 'P1')

-- The API still shows these rows on their page, so the flag must skip them.
-- The match uses the full key, the same as the MERGE.
DELETE FROM {removed_table_name} AS removed
USING (
    SELECT
        column1 AS review_id,
        column2 AS product_id,
        column3 AS reference_sku
    FROM VALUES {values}
) AS on_page
WHERE
    removed.review_id = on_page.review_id
    AND removed.product_id = on_page.product_id
    AND removed.reference_sku = on_page.reference_sku;
