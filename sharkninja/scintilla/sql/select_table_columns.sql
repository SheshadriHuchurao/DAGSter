SELECT
    column_name,
    data_type,
    numeric_precision,
    numeric_scale
FROM information_schema.columns
WHERE
    table_schema = '{schema_name}'
    AND table_name = '{table}';
