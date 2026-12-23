-- The result of the COPY just run, one row per file. Read as an object:
-- when COPY skips every file, it returns only a status row.

SELECT
    copy_result.file_name,
    copy_result.r:"status"::VARCHAR AS status,
    copy_result.r:"rows_parsed"::NUMBER AS rows_parsed,
    copy_result.r:"rows_loaded"::NUMBER AS rows_loaded,
    copy_result.r:"errors_seen"::NUMBER AS errors_seen,
    copy_result.r:"first_error"::VARCHAR AS first_error
FROM (
    SELECT
        object_construct(*) AS r,
        -- The COPY result names each file by its full URL.
        split_part(r:"file"::VARCHAR, '/', -1) AS file_name
    FROM table(result_scan(last_query_id()))
) AS copy_result
WHERE copy_result.file_name IS NOT NULL;
