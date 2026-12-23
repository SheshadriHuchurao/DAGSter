-- The columns the table physically has, which `CREATE TABLE IF NOT
-- EXISTS` lets drift from the ones the script declares.

-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE

SELECT lower(column_name) AS column_name
FROM information_schema.columns
WHERE
    table_schema = current_schema()
    AND lower(table_name) = lower('{table_name}')
ORDER BY column_name;
