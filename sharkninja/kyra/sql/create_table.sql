-- The run adds Kyra's columns from each file's header before every COPY, so
-- the table starts with the load columns only. Every Kyra column is VARCHAR.

-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE

CREATE TABLE IF NOT EXISTS {table_name} (
    _file_name VARCHAR NOT NULL,
    _file_last_modified TIMESTAMP_NTZ,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
