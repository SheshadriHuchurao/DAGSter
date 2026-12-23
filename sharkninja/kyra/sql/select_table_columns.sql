-- sqlfluff:templater:python:context:schema_name: DUMMY_SCHEMA
-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE

SELECT column_name
FROM information_schema.columns
WHERE
    table_schema = '{schema_name}'
    AND table_name = '{table_name}';
