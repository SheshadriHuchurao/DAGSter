-- How many rows the invoice just copied contributed, read back from the
-- table because the COPY's own result is not returned to the caller.

-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:file_name: DUMMY_FILE

SELECT count(*) AS rows_loaded
FROM {table_name}
WHERE _file_name = '{file_name}';
