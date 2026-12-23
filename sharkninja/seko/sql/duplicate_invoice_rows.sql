-- Whether this invoice file's rows were loaded more than once, counted
-- as distinct `_loaded_at` values and scoped to the file just loaded.

-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:file_name: DUMMY_FILE
-- sqlfluff:templater:python:context:key_column: dummy_key

SELECT
    count(DISTINCT _loaded_at) AS load_events,
    count(*) AS total_rows,
    count_if({key_column} IS NULL) AS rows_without_key
FROM {table_name}
WHERE _file_name = '{file_name}';
