SELECT column_name
FROM information_schema.columns
WHERE
    table_schema = '{domain_name}'
    AND table_name = '{data_set_name}'
ORDER BY ordinal_position;
