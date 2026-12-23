-- The table decides which files loaded, as Snowflake's load history expires
-- after 64 days. It also gives each file's S3 time and row count.

-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE

SELECT
    -- _file_name is the stage path, kyra-exports/<file>.
    split_part(_file_name, '/', -1) AS file_name,
    max(_file_last_modified) AS file_last_modified,
    count(*) AS row_count
FROM {table_name}
GROUP BY _file_name;
