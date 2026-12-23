-- Guards dropping a backup: the name the operator gave must exist first.

SELECT lower(table_name) AS table_name
FROM information_schema.tables
WHERE
    table_schema = current_schema()
    AND lower(table_name) = lower('{table_name}');
