-- sqlfluff:templater:python:context:schema_name: DUMMY_SCHEMA
-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:file_format: DUMMY_SCHEMA.DUMMY_FORMAT
-- sqlfluff:templater:python:context:id_column: DUMMY_ID
-- sqlfluff:templater:python:context:data_column: DUMMY_COLUMN

CREATE SCHEMA IF NOT EXISTS {schema_name};

CREATE FILE FORMAT IF NOT EXISTS {file_format}
TYPE = 'JSON'
STRIP_OUTER_ARRAY = TRUE;

CREATE TABLE IF NOT EXISTS {table_name} (
    {id_column} STRING,
    {data_column} VARIANT,
    _retrieved_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
