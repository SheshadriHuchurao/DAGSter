-- A rebuild drops the comment, clustering key and transient storage, so the job
-- reads them first and refuses a table that has one.

SELECT
    comment,
    clustering_key,
    is_transient
FROM information_schema.tables
WHERE
    table_schema = current_schema()
    AND lower(table_name) = lower('{table_name}');
