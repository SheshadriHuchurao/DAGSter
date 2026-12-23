-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:run_id: dummy-run

SELECT COUNT(*) AS row_count
FROM {table_name}
WHERE _run_id = '{run_id}';
