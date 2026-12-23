-- sqlfluff:templater:python:context:batch_table_name: DUMMY_BATCH
-- sqlfluff:templater:python:context:key_values: json_data:"Id"::VARCHAR
-- sqlfluff:templater:python:context:keyless_condition: json_data:"Id" IS NULL

-- The code reads these three columns by position, so keep this order.
SELECT
    COUNT(*) AS row_count,
    COUNT(DISTINCT {key_values}) AS key_count,
    COUNT_IF({keyless_condition}) AS keyless_count
FROM {batch_table_name};
