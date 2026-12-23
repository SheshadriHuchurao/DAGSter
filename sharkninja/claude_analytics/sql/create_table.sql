-- sqlfluff:templater:python:context:schema_name: DUMMY_SCHEMA
-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:column_name: DUMMY_COLUMN

CREATE SCHEMA IF NOT EXISTS {schema_name};
CREATE TABLE IF NOT EXISTS {table_name} (
    {column_name} VARIANT,
    _report_date DATE,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
