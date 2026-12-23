-- Column order matters: the loader writes `_loaded_at` and `_file_name` last,
-- so a rebuild must keep the definition's order.

SELECT lower(column_name) AS column_name
FROM information_schema.columns
WHERE
    table_schema = current_schema()
    AND lower(table_name) = lower('{table_name}')
ORDER BY ordinal_position;
